package main

import (
	"fmt"
	"os"
	"os/signal"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

const connectString = "amqp://guest:guest@localhost:5672/"

func main() {
	fmt.Println("Starting Peril server...")

	// open connection
	connection, _ := amqp.Dial(connectString)
	defer connection.Close()
	fmt.Print("connection successful")

	rabbitChan, _ := connection.Channel()
	playingState := routing.PlayingState{
		IsPaused: true,
	}
	pubsub.PublishJSON(rabbitChan, routing.ExchangePerilDirect, routing.PauseKey, playingState)

	// listen for interrupts
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	<-signalChan
	fmt.Print("signal received")
	connection.Close()
}
