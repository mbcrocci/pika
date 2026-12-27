package pika

import (
	"context"
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sourcegraph/conc/pool"
)

func TestConsumeRetriesWithFullPool(t *testing.T) {
	deliveries := make(chan amqp.Delivery, 1)
	deliveries <- amqp.Delivery{Body: []byte(`"event"`)}
	close(deliveries)

	// The first delivery occupies the only worker, leaving none to run a nested task.
	ch := &amqpChannel{
		delivery: deliveries,
		logger:   nullLogger{},
		protocol: JsonProtocol{},
		pool:     pool.New().WithContext(context.Background()).WithMaxGoroutines(1),
	}
	retried := make(chan struct{})
	attempts := 0
	ch.Consume(func(ctx context.Context, msg Message) error {
		attempts++
		if attempts == 1 {
			return errors.New("temporary failure")
		}
		var event string
		if err := msg.Bind(&event); err != nil || event != "event" {
			t.Errorf("unexpected message on retry: %q, %v", event, err)
		}
		close(retried)
		return nil
	}, ConsumerOptions{autoACK: true}.WithRetry())

	select {
	case <-retried:
	case <-time.After(2 * time.Second):
		t.Fatal("retry blocked while the worker pool was full")
	}
	if err := ch.pool.Wait(); err != nil {
		t.Fatal(err)
	}
}
