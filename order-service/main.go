package main

import (
	"context"
	"encoding/json"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/brianvoe/gofakeit/v6"
	"github.com/segmentio/kafka-go"
)

func randomInterval(r *rand.Rand, a, b int) time.Duration {
	if b < a {
		a, b = b, a
	}
	x := a + r.Intn(b-a+1)
	log.Printf("Sleeping %d seconds...", x)
	return time.Duration(x) * time.Second
}

func writeOrderToKafka(ctx context.Context, w *kafka.Writer, o Order) error {
	data, err := json.Marshal(o)
	if err != nil {
		return err
	}

	return w.WriteMessages(ctx,
		kafka.Message{
			Key:   []byte(o.ID),
			Value: data,
		},
	)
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

	// Seed randomness once
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	gofakeit.Seed(time.Now().UnixNano())

	w := &kafka.Writer{
		Addr:         kafka.TCP(KAFKA_BOOTSTRAP_SERVERS),
		Topic:        ORDER_KAFKA_TOPIC,
		Balancer:     &kafka.LeastBytes{},
		WriteTimeout: 10 * time.Second,
	}

	// Graceful shutdown (docker stop / ctrl+c)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("Shutting down...")
			return
		default:

			time.Sleep(randomInterval(r, 5, 10))

			order := Order{
				ID:        gofakeit.UUID(),
				Name:      gofakeit.Name(),
				Email:     gofakeit.Email(),
				Quantity:  gofakeit.IntRange(1, 10),
				Price:     gofakeit.Price(9.99, 999.99),
				CreatedAt: time.Now().UTC(),
			}
			// write order to kafka
			err := writeOrderToKafka(ctx, w, order)
			if err != nil {

				log.Fatal("failed to pass order with id :"+order.ID+". Cause: ", err)

			} else {

				log.Printf("Order with id=%s successfully passed\n", order.ID)

			}

		}
	}
}
