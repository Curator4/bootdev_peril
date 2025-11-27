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

	// channels
	moveChannel, _ := connection.Channel()
	logChannel, _ := connection.Channel()

	// move subscription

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
			defer fmt.Println(">")

			switch moveOutcome {
			case gamelogic.MoveOutcomeSamePlayer:
				return pubsub.NackDiscard
			case gamelogic.MoveOutComeSafe:
				return pubsub.Ack
			case gamelogic.MoveOutcomeMakeWar:
				// ch5 l6 1. Update the "move" handler so that when detects MakeOutcomeMakeWar,
				// 1.1 Publish a message to the "topic" exchange with the routing key $WARPREFIX.$USERNAME. routing.WarRecognitionsPrefix contains the $WARPREFIX constant, and the $USERNAME should be the name of the player consuming the move.
				routingKey := routing.WarRecognitionsPrefix + "." + username
				fmt.Printf("WAR DETECTED! Publishing to exchange=%s, key=%s\n", routing.ExchangePerilTopic, routingKey)
				err := pubsub.PublishJSON(
					moveChannel,
					routing.ExchangePerilTopic,
					routingKey,
					gamelogic.RecognitionOfWar{
						Attacker: move.Player,
						Defender: gamestate.GetPlayerSnap(),
					},
				)
				if err != nil {
					fmt.Printf("ERROR publishing war message: %v\n", err)
					return pubsub.NackRequeue
				} else {
					fmt.Printf("War message published successfully\n")
				}
				return pubsub.Ack
			default:
				return pubsub.NackDiscard
			}
		},
	)

	// war subscription
	err = pubsub.SubscribeJSON(
		connection,
		routing.ExchangePerilTopic,
		"war",
		routing.WarRecognitionsPrefix+".*",
		pubsub.Durable,
		// warhandler
		func(rw gamelogic.RecognitionOfWar) pubsub.Acktype {
			defer fmt.Println("> ")
			outcome, winner, loser := gamestate.HandleWar(rw)
			var logMessage string

			switch outcome {
			case gamelogic.WarOutcomeNotInvolved:
				return pubsub.NackRequeue
			case gamelogic.WarOutcomeNoUnits:
				return pubsub.NackDiscard
			case gamelogic.WarOutcomeOpponentWon, gamelogic.WarOutcomeYouWon:
				logMessage = fmt.Sprintf("%s won a war against %s", winner, loser)
				if err := pubsub.PublishLog(logChannel, rw.Attacker.Username, logMessage); err != nil {
					return pubsub.NackRequeue
				}
				return pubsub.Ack
			case gamelogic.WarOutcomeDraw:
				logMessage = fmt.Sprintf("A war between %s and %s resulted in a draw", winner, loser)
				if err := pubsub.PublishLog(logChannel, rw.Attacker.Username, logMessage); err != nil {
					return pubsub.NackRequeue
				}
				return pubsub.Ack
			default:
				fmt.Println("error resolving war")
				return pubsub.NackDiscard
			}
		},
	)
	if err != nil {
		fmt.Printf("Failed to subscribe to war queue: %v\n", err)
		return
	}
	fmt.Println("War subscription successful")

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
			move, err := gamestate.CommandMove(inputs)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
				continue
			}
			pubsub.PublishJSON(
				moveChannel,
				routing.ExchangePerilTopic,
				routing.ArmyMovesPrefix+"."+username,
				move,
			)
			fmt.Println("move published successfully")
		case "status":
			gamestate.CommandStatus()
		case "help":
			gamelogic.PrintClientHelp()
		case "spam":
			if len(inputs) != 2 {
				fmt.Println("need exactly 2 args")
				continue
			}

			n, err := strconv.Atoi(inputs[1])
			if err != nil {
				fmt.Println("argument to spam needs to be an integer")
				continue
			}

			for range n {
				malLog := gamelogic.GetMaliciousLog()
				pubsub.PublishLog(logChannel, username, malLog)
			}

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
