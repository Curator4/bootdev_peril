package main

import (
	"fmt"
	"os"
	"os/signal"
	"strconv"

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

	// ch4 l4 - routing pattersn
	// 1. Each game client should subscribe to moves from other players before starting its REPL.
	pubsub.SubscribeJSON(
		connection,
		routing.ExchangePerilTopic,           // 3. Use the peril_topic exchange.
		routing.ArmyMovesPrefix+"."+username, // 2. Use army_moves.username as the queue name, where username is the name of the player.
		routing.ArmyMovesPrefix+".*",         // 1. Bind to the army_moves.* routing key.
		pubsub.Transient,                     // 4. Use a transient queue
		// 5. The handler for new messages should use the GameState's HandleMove method and then print a new > prompt for the user.
		func(move gamelogic.ArmyMove) pubsub.Acktype {
			moveOutcome := gamestate.HandleMove(move)
			fmt.Println(">")

			switch moveOutcome {
			case gamelogic.MoveOutcomeSamePlayer:
				return pubsub.NackDiscard
			case gamelogic.MoveOutComeSafe, gamelogic.MoveOutcomeMakeWar:
				return pubsub.Ack
			default:
				return pubsub.NackDiscard
			}
		},
	)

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
			// ch4 l4 - routing patterns
			// 2. The move command in the REPL should now publish a move.
			ch, _ := connection.Channel()
			var units []gamelogic.Unit
			for _, element := range inputs[2:] {
				unitNumber, _ := strconv.Atoi(element)
				units = append(units, gamestate.Player.Units[unitNumber])
			}
			pubsub.PublishJSON(
				ch,
				routing.ExchangePerilTopic,
				routing.ArmyMovesPrefix+"."+username,
				gamelogic.ArmyMove{
					Player:     gamestate.Player,
					Units:      units,
					ToLocation: gamelogic.Location(inputs[1]),
				},
			)
			fmt.Println("move published successfully")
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
