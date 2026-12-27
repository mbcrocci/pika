# pika
A small RabbitMQ utility wrapper for go services

It provides a simpler abstraction to ease setting up services that communicate with RabbitMQ.
To keep simplicity it makes a few assumptions:
- There is only need for `Topic Exchanges`
- Message body has a format (JSON by default)

Features:
- Consume messages from RabbitMQ
- Publish messages to RabbitMQ
- RPC calls using Direct Reply-to
- PubSub using in-memory communication
- Retry (in memory) for unhandled messages
- Configurable logger
- Configurable protocol (JSON by default)
- Configurable concurrency
- Maintains the connection and channels for you

If you need more features consider a mixed used of the library or simply an alternative.

## PubSub

Try this example without a RabbitMQ server. Save it as `main.go` in a Go module,
run `go get github.com/mbcrocci/pika/v2`, then run `go run .`. It prints `Hello, Ada!`.

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/mbcrocci/pika/v2"
)

type MsgEvent struct {
	Name string `json:"name"`
}

func greet(ctx context.Context, msg pika.Message) error {
	var event MsgEvent
	if err := msg.Bind(&event); err != nil {
		return err
	}
	fmt.Printf("Hello, %s!\n", event.Name)
	return nil
}

func main() {
	conn := pika.NewPubSub()
	if err := conn.Connect(""); err != nil {
		log.Fatal(err)
	}
	defer conn.Disconnect()

	opts := pika.NewConsumerOptions("events", "greeting", "greetings")
	if err := conn.Consume(greet, opts); err != nil {
		log.Print(err)
		return
	}

	dest := pika.PublishOptions{Exchange: "events", Topic: "greeting"}
	if err := conn.Publish(MsgEvent{Name: "Ada"}, dest); err != nil {
		log.Print(err)
	}
}
```

The in-memory connector matches the exchange and topic exactly. It calls the
registered consumers synchronously and does not retry consumer errors.

## Connecting to RabbitMQ

For a long-running service, use the same `greet` function with a RabbitMQ
connector. Pass the broker URL to `serve` and cancel its context to stop.
Keep the connection open while consumers and publishers are using it.

```go
func serve(ctx context.Context, url string) error {
	conn := pika.NewRabbitConnector().WithContext(ctx)
	if err := conn.Connect(url); err != nil {
		return err
	}
	defer conn.Disconnect()

	opts := pika.NewConsumerOptions("events", "greeting", "greetings").
		SetDurable().
		WithRetry()
	if err := conn.Consume(greet, opts); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}
```

## Consuming messages

`Consume` accepts a function or method with the signature
`func(context.Context, pika.Message) error`. Use `msg.Bind(&event)` to decode
the body with the configured protocol (JSON by default).

### Consumer Options

`NewConsumerOptions(exchange, topic, queue)` takes the exchange name, routing
key and queue name, in that order. Chain options on its return value:

- `SetDurable()` declares a durable queue and disables automatic deletion.
- `SetPrefetch(n)` limits the number of unacknowledged deliveries (0 means unlimited).
- `WithRetry()` retries handler errors in memory with exponential backoff.
  It takes no arguments. The broker delivery is acknowledged before the handler
  runs, so pending retries do not survive a process restart.

## Publishing

Use `conn.Publish(message, pika.PublishOptions{Exchange: "events", Topic: "greeting"})`
as in the PubSub example. The RabbitMQ connector reuses a publishing channel
for subsequent calls with the same options.
