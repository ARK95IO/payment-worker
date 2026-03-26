package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/lipsig/payment-worker/internal/config"
	"github.com/lipsig/payment-worker/internal/consumer"
	"github.com/lipsig/payment-worker/internal/payment"
)

func main() {
	log.Println("[payment-worker] Starting...")

	cfg := config.Load()

	stripeClient := payment.NewStripeClient(cfg.StripeSecretKey)
	db := config.ConnectDB(cfg.DatabaseURL)
	redis := config.ConnectRedis(cfg.RedisURL)
	defer db.Close()
	defer redis.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	orderConsumer := consumer.NewOrderConsumer(cfg.KafkaBrokers, stripeClient, db, redis)
	go orderConsumer.Start(ctx)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	log.Println("[payment-worker] Shutting down...")
	cancel()
}
