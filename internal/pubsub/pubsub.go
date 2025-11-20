package pubsub

import (
	"context"
	"encoding/json"
	amqp "github.com/rabbitmq/amqp091-go"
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
