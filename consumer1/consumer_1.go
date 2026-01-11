package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/elastic/go-elasticsearch/v9"
)

type KeyPayload struct {
	Schema  interface{} `json:"schema"`
	Payload struct {
		ID int32 `json:"id"`
	} `json:"payload"`
}

type User struct {
	ID        int64  `json:"id"`
	FirstName string `json:"first_name"`
	LastName  string `json:"last_name"`
	Email     string `json:"email"`
}

type ValuePayload struct {
	Schema  interface{} `json:"schema"`
	Payload struct {
		Before *User       `json:"before"`
		After  *User       `json:"after"`
		Op     string      `json:"op"`
		Source interface{} `json:"source"`
	} `json:"payload"`
}

func main() {
	// Initialize Elasticsearch client
	esCfg := elasticsearch.Config{
		APIKey: "TTA4Vlg1c0JBckdIcUpIdDNxN2g6dXZRWDZRUE1PZVpvcUlRcjduVXVRdw==",
		Addresses: []string{
			"http://localhost:9200",
		},
	}
	es, err := elasticsearch.NewTypedClient(esCfg)
	if err != nil {
		fmt.Printf("Failed to create Elasticsearch client: %s\n", err)
		os.Exit(1)
	}
	fmt.Println("Connected to Elasticsearch")

	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		// User-specific properties that you must set
		"bootstrap.servers": "localhost:9092",
		// Fixed properties
		// "security.protocol": "SASL_SSL",
		// "sasl.mechanisms":   "PLAIN",
		// "debug":           "all",
		"client.id":         "consumer2",
		"group.id":          "kafka-go-getting-started-2",
		"auto.offset.reset": "earliest"})

	if err != nil {
		fmt.Printf("Failed to create consumer: %s", err)
		os.Exit(1)
	}

	topic := "dbserver1.inventory.customers"
	err = c.SubscribeTopics([]string{topic}, nil)
	// Set up a channel for handling Ctrl-C, etc
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	// Process messages
	run := true
	for run {
		select {
		case sig := <-sigchan:
			fmt.Printf("Caught signal %v: terminating\n", sig)
			run = false
		default:
			ev, err := c.ReadMessage(100 * time.Millisecond)
			if err != nil {
				// Errors are informational and automatically handled by the consumer
				continue
			}
			// fmt.Printf("Consumed event from topic %s: key = %-10s value = %s\n",
			//     *ev.TopicPartition.Topic, string(ev.Key), string(ev.Value))

			// Extract user ID from the key
			var keyData KeyPayload
			if err := json.Unmarshal(ev.Key, &keyData); err != nil {
				fmt.Printf("Error parsing key: %v\n", err)
				continue
			}

			fmt.Println("----------------------------")
			userID := keyData.Payload.ID
			fmt.Printf("Extracted User ID: %d\n", userID)

			// Handle tombstone events (null value for deleted records)
			if ev.Value == nil {
				fmt.Println("Tombstone event detected (null value)")
				ctx := context.Background()
				docID := strconv.Itoa(int(userID))
				_, err := es.Delete("users", docID).Do(ctx)
				if err != nil {
					fmt.Printf("Error deleting document: %v\n", err)
				} else {
					fmt.Printf("✓ Deleted user %d from Elasticsearch (tombstone)\n", userID)
				}
				fmt.Println("----------------------------")
				continue
			}

			// Extract user data from the value (before and after)
			var valueData ValuePayload
			if err := json.Unmarshal(ev.Value, &valueData); err != nil {
				fmt.Printf("Error parsing value: %v\n", err)
				continue
			}

			fmt.Printf("Operation: %s\n", valueData.Payload.Op)

			if valueData.Payload.Before != nil {
				fmt.Printf("Before: ID=%d, Name=%s %s, Email=%s\n",
					valueData.Payload.Before.ID,
					valueData.Payload.Before.FirstName,
					valueData.Payload.Before.LastName,
					valueData.Payload.Before.Email)
			} else {
				fmt.Println("Before: null (INSERT operation)")
			}

			if valueData.Payload.After != nil {
				fmt.Printf("After: ID=%d, Name=%s %s, Email=%s\n",
					valueData.Payload.After.ID,
					valueData.Payload.After.FirstName,
					valueData.Payload.After.LastName,
					valueData.Payload.After.Email)
			} else {
				fmt.Println("After: null (DELETE operation)")
			}

			// Update Elasticsearch based on operation type
			ctx := context.Background()
			docID := strconv.Itoa(int(userID))

			switch valueData.Payload.Op {
			case "c", "r": // Create or Read (initial snapshot)
				if valueData.Payload.After != nil {
					_, err := es.Index("users").
						Id(docID).
						Document(valueData.Payload.After).
						Do(ctx)
					if err != nil {
						fmt.Printf("Error indexing document: %v\n", err)
					} else {
						fmt.Printf("✓ Indexed user %d to Elasticsearch\n", userID)
					}
				}

			case "u": // Update
				if valueData.Payload.After != nil {
					_, err := es.Update("users", docID).
						Doc(valueData.Payload.After).
						Do(ctx)
					if err != nil {
						fmt.Printf("Error updating document: %v\n", err)
					} else {
						fmt.Printf("✓ Updated user %d in Elasticsearch\n", userID)
					}
				}

			case "d": // Delete
				_, err := es.Delete("users", docID).Do(ctx)
				if err != nil {
					fmt.Printf("Error deleting document: %v\n", err)
				} else {
					fmt.Printf("✓ Deleted user %d from Elasticsearch\n", userID)
				}
			}

			fmt.Println("----------------------------")
		}
	}

	c.Close()

}
