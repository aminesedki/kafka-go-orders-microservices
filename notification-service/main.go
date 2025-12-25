package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/segmentio/kafka-go"
)

type Transaction struct {
	ID         string  `json:"id"`
	Name       string  `json:"name"`
	Email      string  `json:"email"`
	TotalCoast float64 `json:"total_cost"`
}

func main() {
	// env kafka bootstrap server
	KAFKA_BOOTSTRAP_SERVERS := os.Getenv("KAFKA_BOOTSTRAP_SERVERS")
	if KAFKA_BOOTSTRAP_SERVERS == "" {
		KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
	}

	const ORDER_PROCESSED_KAFKA_TOPIC string = "order-processed"
	EMAILS_SENT := []string{}
	// kafka reader
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{KAFKA_BOOTSTRAP_SERVERS},
		Topic:   ORDER_PROCESSED_KAFKA_TOPIC,
	})
	defer r.Close()

	// Graceful shutdown (docker stop / ctrl+c)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Println("Started sending out emails...")

	for {
		msg, err := r.ReadMessage(ctx) // blocks until message arrives
		if err != nil {
			// When ctx is canceled, ReadMessage returns an error; exit cleanly.
			if ctx.Err() != nil {
				log.Println("shutting down")
				return
			}
			log.Printf("read error: %v", err)
			continue
		}

		// get transaction from message
		var transaction Transaction
		if err := json.Unmarshal(msg.Value, &transaction); err != nil {
			log.Printf("bad message (offset=%d): %v", msg.Offset, err)
			continue
		}

		email := transaction.Email
		log.Printf("Sending email to: %s\n", email)
		EMAILS_SENT = append(EMAILS_SENT, email)
		log.Printf("Number of emails sent is : %d\n", len(EMAILS_SENT))

	}
}
