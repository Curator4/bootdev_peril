package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
)

type SimpleQueueType int

const (
	Durable SimpleQueueType = iota
	Transient
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	jsonData, _ := json.Marshal(val)
	publishingStruct := amqp.Publishing{
		ContentType: "application/json",
		Body:        jsonData,
	}
	err := ch.PublishWithContext(context.Background(), exchange, key, false, false, publishingStruct)
	return err
}

func DeclareAndBind(
	conn *amqp.Connection,
	exchange, queueName, key string,
	queueType SimpleQueueType,
) (*amqp.Channel, amqp.Queue, error) {
	c, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, err
	}

	durable := queueType == Durable
	queue, err := c.QueueDeclare(
		queueName,
		durable,  // durable
		!durable, // autoDelete
		!durable, // exclusive
		false,    // noWait
		nil,      // args
	)
	if err != nil {
		return nil, amqp.Queue{}, err
	}

	err = c.QueueBind(queueName, key, exchange, false, nil)
	return c, queue, err
}

func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange, queueName, key string,
	queueType SimpleQueueType,
	handler func(T),
) error {
	// 1. Call DeclareAndBind to make sure that the given queue exists and is bound to the exchange
	c, _, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}

	// 2. Get a new chan of amqp.Delivery structs by using the channel.Consume method.
	deliveryChan, err := c.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	// 3. Start a goroutine that ranges over the channel of deliveries, and for each message:
	go func() {
		for delivery := range deliveryChan {
			// 3.1 Unmarshal the body (raw bytes) of each message delivery into the (generic) T type.
			var body T
			err := json.Unmarshal(delivery.Body, &body)
			if err != nil {
				fmt.Print("failed to unmarshal body")
			}

			// 3.2 Call the given handler function with the unmarshaled message
			handler(body)

			// 3.3 Acknowledge the message with delivery.Ack(false) to remove it from the queue
			delivery.Ack(false)
		}
	}()
	return nil
}
