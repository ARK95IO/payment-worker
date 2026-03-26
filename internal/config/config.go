package config

import (
	"context"
	"database/sql"
	"log"
	"os"

	"github.com/go-redis/redis/v9"
	_ "github.com/lib/pq"
)

type Config struct {
	KafkaBrokers   string
	StripeSecretKey string
	DatabaseURL    string
	RedisURL       string
}

func Load() *Config {
	return &Config{
		KafkaBrokers:   getEnv("KAFKA_BROKERS", "localhost:9092"),
		StripeSecretKey: getEnv("STRIPE_SECRET_KEY", ""),
		DatabaseURL:    getEnv("DATABASE_URL", "postgresql://eco:eco_secret@localhost:5432/eco_payments"),
		RedisURL:       getEnv("REDIS_URL", "redis://localhost:6379"),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func ConnectDB(url string) *sql.DB {
	db, err := sql.Open("postgres", url)
	if err != nil {
		log.Fatalf("[DB] Failed to connect: %v", err)
	}
	if err = db.Ping(); err != nil {
		log.Fatalf("[DB] Ping failed: %v", err)
	}
	log.Println("[DB] Connected to PostgreSQL")
	return db
}

func ConnectRedis(url string) *redis.Client {
	opt, _ := redis.ParseURL(url)
	rdb := redis.NewClient(opt)
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		log.Fatalf("[Redis] Connection failed: %v", err)
	}
	log.Println("[Redis] Connected")
	return rdb
}
