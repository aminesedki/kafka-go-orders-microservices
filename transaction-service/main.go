package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

func writeTransactionToKafka(ctx context.Context, w *kafka.Writer, t Transaction) error {
	data, err := json.Marshal(t)
	if err != nil {
		return err
	}

	return w.WriteMessages(ctx,
		kafka.Message{
			Key:   []byte(t.ID),
			Value: data,
		},
	)
}

type Transaction struct {
	ID         string  `json:"id"`
	Name       string  `json:"name"`
	Email      string  `json:"email"`
	TotalCoast float64 `json:"total_cost"`
}

type Order struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Email     string    `json:"email"`
	Quantity  int       `json:"quantity"`
	Price     float64   `json:"price"`
	CreatedAt time.Time `json:"created_at"`
}

func main() {
	// env kafka bootstrap server
	KAFKA_BOOTSTRAP_SERVERS := os.Getenv("KAFKA_BOOTSTRAP_SERVERS")
	if KAFKA_BOOTSTRAP_SERVERS == "" {
		KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
	}

	const ORDER_KAFKA_TOPIC string = "order-details"
	const ORDER_PROCESSED_KAFKA_TOPIC string = "order-processed"

	// kafka writer
	w := &kafka.Writer{
		Addr:         kafka.TCP(KAFKA_BOOTSTRAP_SERVERS),
		Topic:        ORDER_PROCESSED_KAFKA_TOPIC,
		Balancer:     &kafka.LeastBytes{},
		WriteTimeout: 10 * time.Second,
	}
	defer w.Close()

	// kafka reader
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{KAFKA_BOOTSTRAP_SERVERS},
		Topic:   ORDER_KAFKA_TOPIC,
	})
	defer r.Close()

	// Graceful shutdown (docker stop / ctrl+c)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Println("Started processing transactions...")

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

		// get Order from message
		var order Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("bad message (offset=%d): %v", msg.Offset, err)
			continue
		}

		// create transaction
		transaction := Transaction{
			ID:         order.ID,
			Name:       order.Name,
			Email:      order.Email,
			TotalCoast: float64(order.Quantity) * order.Price,
		}

		// write transaction to kafka
		err = writeTransactionToKafka(ctx, w, transaction)
		if err != nil {

			log.Printf("failed to process transaction with id :"+transaction.ID+". Cause: ", err)

		} else {

			log.Printf("Transaction with id=%s successfully processed\n", transaction.ID)

		}

	}
}
