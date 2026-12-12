// Package kafka holds generic consumer setup shared by any service that
// reads from Kafka. Producing and relaying (the outbox pattern) lives in
// internal/outbox instead; this package covers the consume side only.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// Handler processes one Kafka message. Returning an error retries the same
// message, unless the error is marked Permanent. Handlers must be safe to
// call more than once for the same message (idempotent).
type Handler func(ctx context.Context, msg kafka.Message) error

var errPermanent = errors.New("permanent")

// Permanent marks an error that no retry can fix, such as a malformed
// payload. The message goes to the dead letter topic instead.
func Permanent(err error) error {
	return fmt.Errorf("%w: %w", errPermanent, err)
}

// IsPermanent reports whether err was marked with Permanent.
func IsPermanent(err error) bool {
	return errors.Is(err, errPermanent)
}

const (
	initialBackoff = time.Second
	maxBackoff     = 30 * time.Second
)

type messageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// DeadLetterTopic names the dead letter topic for a topic and consumer
// group, one per group since groups fail independently. Services create it
// at startup.
func DeadLetterTopic(topic, groupID string) string {
	return topic + "." + groupID + ".dlq"
}

type Consumer struct {
	reader     messageReader
	deadLetter messageWriter
	handler    Handler
	backoff    time.Duration
}

func NewConsumer(brokers []string, topic, groupID string, handler Handler) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: groupID, // consumer group: partitions are balanced across instances sharing this ID
	})
	deadLetter := &kafka.Writer{
		Addr:  kafka.TCP(brokers...),
		Topic: DeadLetterTopic(topic, groupID),
	}
	return &Consumer{reader: reader, deadLetter: deadLetter, handler: handler, backoff: initialBackoff}
}

// Run reads and processes messages until ctx is canceled. Offsets are
// committed only once a message is handled or dead lettered. The next
// message is not fetched before then, because the reader has already moved
// past the current one and a later commit would skip it for good.
func (c *Consumer) Run(ctx context.Context) {
	defer c.reader.Close()
	defer c.deadLetter.Close()

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return // shutting down
			}
			log.Printf("kafka: fetch message: %v", err)
			continue
		}

		if !c.process(ctx, msg) {
			return // shutting down, uncommitted message is redelivered on restart
		}

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("kafka: commit offset %d: %v", msg.Offset, err)
		}
	}
}

// process retries msg with exponential backoff until it is handled or dead
// lettered. It returns false if ctx is canceled first.
func (c *Consumer) process(ctx context.Context, msg kafka.Message) bool {
	delay := c.backoff
	for {
		err := c.handler(ctx, msg)
		if errors.Is(err, errPermanent) {
			log.Printf("kafka: dead lettering %s partition %d offset %d: %v", msg.Topic, msg.Partition, msg.Offset, err)
			err = c.deadLetter.WriteMessages(ctx, kafka.Message{Key: msg.Key, Value: msg.Value, Headers: msg.Headers})
		}
		if err == nil {
			return true
		}
		log.Printf("kafka: %s partition %d offset %d, retrying in %s: %v", msg.Topic, msg.Partition, msg.Offset, delay, err)

		select {
		case <-ctx.Done():
			return false
		case <-time.After(delay):
		}
		delay = min(delay*2, maxBackoff)
	}
}
