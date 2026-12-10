package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/mvar0010/high-throughput-payments/internal/kafkatest"
)

// Regression test for #39: consumers in one group, started on a broker
// where none of their topics exist yet, must receive messages, and each
// topic must get its configured partition count rather than the single
// partition Kafka auto creates.
func TestStart_ConsumesWhenTopicsDoNotExistYet(t *testing.T) {
	brokers := kafkatest.Brokers(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	received := make(chan string, 10)
	record := func(_ context.Context, m kafka.Message) error {
		received <- m.Topic
		return nil
	}
	subs := []Subscription{
		{Topic: "orders.wide", Partitions: 12, Handler: record},
		{Topic: "orders.narrow", Partitions: 3, Handler: record},
	}
	if err := Start(ctx, brokers, "test-group", subs); err != nil {
		t.Fatalf("start: %v", err)
	}

	// Auto creation stays on, as in docker-compose, so a missing topic
	// shows up as an unconsumed message rather than a write error.
	w := &kafka.Writer{Addr: kafka.TCP(brokers...), AllowAutoTopicCreation: true}
	defer w.Close()
	for _, s := range subs {
		produce(t, w, s.Topic)
	}

	got := map[string]bool{}
	timeout := time.After(60 * time.Second)
	for len(got) < len(subs) {
		select {
		case topic := <-received:
			got[topic] = true
		case <-timeout:
			t.Fatalf("consumed from %v, want every subscribed topic", got)
		}
	}

	conn, err := kafka.Dial("tcp", brokers[0])
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, s := range subs {
		for topic, want := range map[string]int{s.Topic: s.Partitions, DeadLetterTopic(s.Topic, "test-group"): 1} {
			parts, err := conn.ReadPartitions(topic)
			if err != nil {
				t.Fatalf("read partitions of %s: %v", topic, err)
			}
			if len(parts) != want {
				t.Errorf("%s partitions = %d, want %d", topic, len(parts), want)
			}
		}
	}
}

// produce retries while an auto created topic is still being set up, which
// the writer reports as an unknown topic.
func produce(t *testing.T, w *kafka.Writer, topic string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := w.WriteMessages(context.Background(), kafka.Message{Topic: topic, Value: []byte("x")})
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("produce to %s: %v", topic, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}
