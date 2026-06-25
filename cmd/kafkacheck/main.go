package main

import (
	"context"
	"fmt"
	"os"

	kafkago "github.com/segmentio/kafka-go"
)

func main() {
	broker := os.Getenv("KAFKA_BROKERS")
	if broker == "" {
		broker = "10.1.92.125:9092"
	}

	topics := []string{"vunet-rum-traces-input", "rum-logs-input", "session-replay-input"}

	for _, topic := range topics {
		conn, err := kafkago.DialLeader(context.Background(), "tcp", broker, topic, 0)
		if err != nil {
			fmt.Printf("%-30s  ERROR: %v\n", topic, err)
			continue
		}

		first, last, err := conn.ReadOffsets()
		conn.Close()

		if err != nil {
			fmt.Printf("%-30s  ERROR reading offsets: %v\n", topic, err)
			continue
		}

		lag := last - first
		fmt.Printf("%-30s  first=%d  last=%d  messages_available=%d\n", topic, first, last, lag)
	}

	// Also check group offsets
	fmt.Println("\nChecking partition count per topic...")
	for _, topic := range topics {
		conn, err := kafkago.Dial("tcp", broker)
		if err != nil {
			fmt.Printf("%-30s  dial error: %v\n", topic, err)
			continue
		}
		partitions, err := conn.ReadPartitions(topic)
		conn.Close()

		if err != nil {
			fmt.Printf("%-30s  partition lookup error: %v\n", topic, err)
			continue
		}

		fmt.Printf("%-30s  partitions=%d\n", topic, len(partitions))
	}
}
