// Package kafkatest starts a throwaway Kafka broker for tests that depend
// on real broker behaviour, such as consumer group partition assignment.
package kafkatest

import (
	"context"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
)

// Brokers starts a single node KRaft broker and returns its addresses. The
// container is removed when the test ends. The module only supports the
// confluent-local image, which runs the same KRaft mode as docker-compose.
func Brokers(t *testing.T) []string {
	t.Helper()
	ctx := context.Background()

	container, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.5.0")
	if err != nil {
		t.Fatalf("kafkatest: start kafka: %v", err)
	}
	t.Cleanup(func() { testcontainers.TerminateContainer(container) })

	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatalf("kafkatest: brokers: %v", err)
	}
	return brokers
}
