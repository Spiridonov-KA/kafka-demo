package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/segmentio/kafka-go"

	"kafka-demo/model"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{"localhost:9092"},
		Topic:    "orders",
		GroupID:  "order-processing-service",
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer reader.Close()

	ctx, cancel := context.WithCancel(context.Background())
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-signals
		fmt.Println("Signal of end was gotten")
		cancel()
	}()

	log.Debug("Consumer is running")

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Error("Reading error:", "error", err)
			os.Exit(1)
		}

		var order model.Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Error("Unmarshal error:", "error", err)
			os.Exit(1)
			continue
		}

		fmt.Printf("Order: %s | user: %s | product: %s | $%.2f\n",
			order.ID, order.UserID, order.Product, order.Amount)
		fmt.Printf("Partition: %d | Offset: %d | Key: %s\n\n",
			msg.Partition, msg.Offset, string(msg.Key))
	}

	fmt.Println("Consumer done.")
}
