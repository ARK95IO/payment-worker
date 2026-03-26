package consumer

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"

	"github.com/go-redis/redis/v9"
	"github.com/lipsig/payment-worker/internal/payment"
	kafka "github.com/segmentio/kafka-go"
)

type OrderEvent struct {
	ID         string  `json:"id"`
	Type       string  `json:"type"`
	CustomerID string  `json:"customerId"`
	TotalAmount float64 `json:"totalAmount"`
	Status     string  `json:"status"`
}

type OrderConsumer struct {
	reader  *kafka.Reader
	stripe  *payment.StripeClient
	db      *sql.DB
	redis   *redis.Client
}

func NewOrderConsumer(brokers string, stripe *payment.StripeClient, db *sql.DB, redis *redis.Client) *OrderConsumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{brokers},
		Topic:    "orders",
		GroupID:  "payment-worker-group",
		MinBytes: 1,
		MaxBytes: 10e6,
	})

	return &OrderConsumer{
		reader: reader,
		stripe: stripe,
		db:     db,
		redis:  redis,
	}
}

func (c *OrderConsumer) Start(ctx context.Context) {
	log.Println("[OrderConsumer] Listening on topic: orders")

	for {
		msg, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[OrderConsumer] Read error: %v", err)
			continue
		}

		var event OrderEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("[OrderConsumer] Parse error: %v", err)
			continue
		}

		if event.Type != "order.created" {
			continue
		}

		log.Printf("[OrderConsumer] Processing order %s — amount: %.2f", event.ID, event.TotalAmount)
		c.processPayment(ctx, event)
	}
}

func (c *OrderConsumer) processPayment(ctx context.Context, event OrderEvent) {
	// 1. Charge via Stripe
	charge, err := c.stripe.CreateCharge(event.CustomerID, event.TotalAmount, "usd")
	if err != nil {
		log.Printf("[OrderConsumer] Stripe charge failed for order %s: %v", event.ID, err)
		c.recordPayment(event.ID, "failed", "", err.Error())
		return
	}

	// 2. Record payment in database
	c.recordPayment(event.ID, "succeeded", charge.ID, "")

	// 3. Cache payment status
	c.redis.Set(ctx, "payment:"+event.ID, "succeeded", 0)

	log.Printf("[OrderConsumer] Payment succeeded for order %s — charge: %s", event.ID, charge.ID)
}

func (c *OrderConsumer) recordPayment(orderID, status, chargeID, errorMsg string) {
	_, err := c.db.Exec(
		`INSERT INTO payments (order_id, status, stripe_charge_id, error_message, created_at)
		 VALUES ($1, $2, $3, $4, NOW())`,
		orderID, status, chargeID, errorMsg,
	)
	if err != nil {
		log.Printf("[OrderConsumer] DB insert error: %v", err)
	}
}
