package main

import (
	"fmt"
	"os"
	"os/signal"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

const connectString = "amqp://guest:guest@localhost:5672/"

func main() {
	fmt.Println("Starting Peril server...")
	gamelogic.PrintServerHelp()

	// open connection
	connection, err := amqp.Dial(connectString)
	if err != nil {
		fmt.Printf("Failed to connect: %v\n", err)
		return
	}
	defer connection.Close()
	fmt.Println("connection successful")

	rabbitChan, err := connection.Channel()
	if err != nil {
		fmt.Printf("Failed to create channel: %v\n", err)
		return
	}

	key := fmt.Sprintf("%s.*", routing.GameLogSlug)
	err = pubsub.SubscribeGob(
		connection,
		routing.ExchangePerilTopic,
		routing.GameLogSlug,
		key,
		pubsub.Durable,
		func(gl routing.GameLog) pubsub.Acktype {
			defer fmt.Print("> ")
			fmt.Printf("Handler called! Received log: %+v\n", gl)
			err := gamelogic.WriteLog(gl)
			if err != nil {
				fmt.Printf("Error writing log: %v\n", err)
				return pubsub.NackRequeue
			}
			fmt.Println("Log written successfully")
			return pubsub.Ack
		},
	)
	if err != nil {
		fmt.Printf("Failed to subscribe to game logs: %v\n", err)
		return
	}
	fmt.Println("Successfully subscribed to game_logs queue")

	// infinite loop
outer:
	for {
		inputs := gamelogic.GetInput()
		if len(inputs) == 0 {
			continue
		}

		switch inputs[0] {
		case "pause":
			fmt.Print("sending pause message")
			pubsub.PublishJSON(rabbitChan, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: true})
		case "resume":
			fmt.Print("sending resume message")
			pubsub.PublishJSON(rabbitChan, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: false})
		case "quit":
			fmt.Print("resume")
			break outer
		default:
			fmt.Print("command not valid")
		}
	}

	// listen for interrupts
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	<-signalChan
	fmt.Print("signal received")
	connection.Close()
}
