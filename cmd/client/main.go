package main

import (
	"fmt"
	"os"
	"os/signal"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/client"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

const connectString = "amqp://guest:guest@localhost:5672/"

func main() {
	fmt.Println("Starting Peril client...")

	// open connection
	connection, err := amqp.Dial(connectString)
	if err != nil {
		fmt.Printf("Failed to connect: %v\n", err)
		return
	}
	defer connection.Close()
	fmt.Println("client connection successful")

	username, err := gamelogic.ClientWelcome()
	if err != nil {
		fmt.Printf("Failed to get username: %v\n", err)
		return
	}
	queueName := fmt.Sprintf("%s.%s", routing.PauseKey, username)
	gamestate := gamelogic.NewGameState(username)
	// 4.5 In the cmd/client package's main function, after creating the game state, call pubsub.SubscribeJSON
	pubsub.SubscribeJSON(
		connection,
		routing.ExchangePerilDirect,
		fmt.Sprintf("pause.%s", username),
		routing.PauseKey,
		pubsub.Transient,
		client.HandlerPause(gamestate),
	)

	_, _, err = pubsub.DeclareAndBind(connection, routing.ExchangePerilDirect, queueName, routing.PauseKey, pubsub.Transient)
	if err != nil {
		fmt.Printf("Failed to declare and bind queue: %v\n", err)
		return
	}
	fmt.Printf("Queue %s declared and bound successfully\n", queueName)

	// gameloop
outer:
	for {
		inputs := gamelogic.GetInput()
		if len(inputs) == 0 {
			continue
		}

		switch inputs[0] {
		case "spawn":
			gamestate.CommandSpawn(inputs)
		case "move":
			move, err := gamestate.CommandMove(inputs)
			if err != nil {
				fmt.Printf("move %s %v", move.ToLocation, move.Units)
			}
		case "status":
			gamestate.CommandStatus()
		case "help":
			gamelogic.PrintClientHelp()
		case "spam":
			fmt.Print("Spamming not allowed yet!")
		case "quit":
			gamelogic.PrintQuit()
			break outer
		default:
			fmt.Print("invalid command")
			continue
		}
	}

	// listen for interrupts
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	<-signalChan
	fmt.Println("signal received")
}
