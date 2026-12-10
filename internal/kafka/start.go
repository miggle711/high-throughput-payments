package kafka

import (
	"context"

	"github.com/mvar0010/high-throughput-payments/internal/outbox"
)

// Subscription is one topic a service consumes and how to handle it.
type Subscription struct {
	Topic      string
	Partitions int
	Handler    Handler
}

// Start creates every subscribed topic and its dead letter topic, then runs
// one consumer per subscription until ctx is canceled. Topics must exist
// before the consumers join: a group that joins first is assigned no
// partitions and does not rebalance when the topics appear.
func Start(ctx context.Context, brokers []string, groupID string, subs []Subscription) error {
	for _, s := range subs {
		if err := outbox.EnsureTopic(ctx, brokers, s.Topic, s.Partitions); err != nil {
			return err
		}
		if err := outbox.EnsureTopic(ctx, brokers, DeadLetterTopic(s.Topic, groupID), 1); err != nil {
			return err
		}
	}
	for _, s := range subs {
		go NewConsumer(brokers, s.Topic, groupID, s.Handler).Run(ctx)
	}
	return nil
}
