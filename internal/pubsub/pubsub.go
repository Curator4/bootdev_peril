package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
)

type SimpleQueueType int

const (
	Durable SimpleQueueType = iota
	Transient
)

type Acktype int

const (
	Ack Acktype = iota
	NackRequeue
	NackDiscard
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

	table := amqp.Table{
		"x-dead-letter-exchange": "peril_dlx",
	}

	durable := queueType == Durable
	queue, err := c.QueueDeclare(
		queueName,
		durable,  // durable
		!durable, // autoDelete
		!durable, // exclusive
		false,    // noWait
		table,    // args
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
	handler func(T) Acktype,
) error {
	return subscribe(
		conn,
		exchange, queueName, key,
		queueType,
		handler,
		unmarshalJSON,
	)
}

func SubscribeGob[T any](
	conn *amqp.Connection,
	exchange, queueName, key string,
	queueType SimpleQueueType,
	handler func(T) Acktype,
) error {
	return subscribe(
		conn,
		exchange, queueName, key,
		queueType,
		handler,
		unmarshalGob,
	)
}

func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {
	var buffer bytes.Buffer
	enc := gob.NewEncoder(&buffer)
	err := enc.Encode(val)
	if err != nil {
		return err
	}

	publishingStruct := amqp.Publishing{
		ContentType: "application/gob",
		Body:        buffer.Bytes(),
	}
	err = ch.PublishWithContext(context.Background(), exchange, key, false, false, publishingStruct)
	if err != nil {
		return err
	}

	return nil
}

func PublishLog(ch *amqp.Channel, username, message string) error {
	gl := routing.GameLog{
		CurrentTime: time.Now(),
		Message:     message,
		Username:    username,
	}

	err := PublishGob(ch, routing.ExchangePerilTopic, routing.GameLogSlug+"."+username, gl)
	if err != nil {
		return err
	}

	return nil
}

func subscribe[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) Acktype,
	unmarshaller func([]byte) (T, error),
) error {
	// 1. Call DeclareAndBind to make sure that the given queue exists and is bound to the exchange
	c, _, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}
	c.Qos(10, 0, true)

	// 2. Get a new chan of amqp.Delivery structs by using the channel.Consume method.
	deliveryChan, err := c.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	// 3. Start a goroutine that ranges over the channel of deliveries, and for each message:
	go func() {
		for delivery := range deliveryChan {
			// 3.1 Unmarshal the body (raw bytes) of each message delivery into the (generic) T type.
			body, err := unmarshaller(delivery.Body)
			if err != nil {
				fmt.Print("failed to unmarshal body")
				delivery.Nack(false, false)
				continue
			}

			// 3.2 Call the given handler function with the unmarshaled message
			acktype := handler(body)

			// 3.3 Acknowledge the message with delivery.Ack(false) to remove it from the queue
			switch acktype {
			case Ack:
				delivery.Ack(false)
				fmt.Println("acked")
			case NackRequeue:
				delivery.Nack(false, true)
				fmt.Println("nacked, requeue")
			case NackDiscard:
				delivery.Nack(false, false)
				fmt.Println("nacked, no requeue")
			}
		}
	}()
	return nil
}

func unmarshalJSON[T any](delivery []byte) (T, error) {
	var body T
	err := json.Unmarshal(delivery, &body)
	return body, err
}

func unmarshalGob[T any](delivery []byte) (T, error) {
	var body T
	decoder := gob.NewDecoder(bytes.NewBuffer(delivery))
	err := decoder.Decode(&body)
	return body, err
}
