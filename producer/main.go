package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand"
	"net"
	"os"
	"time"

	"github.com/segmentio/kafka-go"

	"kafka-demo/model"
)

func createTopic(log *slog.Logger) {
	conn, err := kafka.Dial("tcp", "localhost:9092")
	if err != nil {
		log.Error("Failed to connect to Kafka:", "error", err)
		os.Exit(1)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		log.Error("Failed to get controller:", "error", err)
		os.Exit(1)
	}

	controllerConn, err := kafka.Dial("tcp", net.JoinHostPort(controller.Host, fmt.Sprintf("%d", controller.Port)))
	if err != nil {
		log.Error("Failed to connect to controller:", "error", err)
		os.Exit(1)
	}
	defer controllerConn.Close()

	err = controllerConn.CreateTopics(kafka.TopicConfig{
		Topic:             "orders",
		NumPartitions:     3,
		ReplicationFactor: 1,
	})
	if err != nil {
		log.Error("Failed to create topic:", "error", err)
		os.Exit(1)
	}

	log.Info("Topic 'orders' is ready")
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	createTopic(log)
	writer := &kafka.Writer{
		Addr:     kafka.TCP("localhost:9092"),
		Topic:    "orders",
		Balancer: &kafka.Hash{},
	}
	defer writer.Close()

	users := []string{"user-1", "user-2", "user-3"}
	products := []string{"iPhone", "MacBook", "AirPods", "iPad"}

	fmt.Println("Producer is running.")

	for i := 1; i <= 10; i++ {
		order := model.Order{
			ID:        fmt.Sprintf("order-%d", i),
			UserID:    users[rand.Intn(len(users))],
			Product:   products[rand.Intn(len(products))],
			Amount:    float64(rand.Intn(90000)+10000) / 100,
			CreatedAt: time.Now(),
		}

		value, err := json.Marshal(order)
		if err != nil {
			log.Error("Sending error:", "error", err)
			os.Exit(1)
		}

		err = writer.WriteMessages(context.Background(),
			kafka.Message{
				Key:   []byte(order.UserID),
				Value: value,
			},
		)
		if err != nil {
			log.Error("Sending error:", "error", err)
			os.Exit(1)
		}

		fmt.Printf("Sent: %s | user: %s | product: %s | $%.2f\n",
			order.ID, order.UserID, order.Product, order.Amount)

		time.Sleep(1 * time.Second)
	}

	fmt.Println("Producer done")
}
