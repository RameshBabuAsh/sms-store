package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"sms-store/internal/db"
	"sms-store/internal/handlers"
	"sms-store/internal/kafka"
	"sms-store/internal/repository"
	"sms-store/internal/service"
)

func main() {
	// Context for lifecycle
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Capture signals for graceful shutdown
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)

	// envs
	mongoURI := os.Getenv("MONGO_URI")
	if mongoURI == "" {
		mongoURI = "mongodb://localhost:27017"
	}

	kafkaBrokersEnv := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokersEnv == "" {
		kafkaBrokersEnv = "localhost:9092"
	}
	brokers := strings.Split(kafkaBrokersEnv, ",")

	// Connect to Mongo
	client, err := db.ConnectMongo(mongoURI)
	if err != nil {
		log.Fatalf("mongo connect error: %v", err)
	}
	defer func() {
		_ = client.Disconnect(context.Background())
	}()

	database := client.Database("smsdb")
	repo := repository.NewSMSRepository(database)
	svc := service.NewSMSService(repo)
	handler := handlers.NewSMSHandler(svc)

	// Start Kafka consumer
	consumer := kafka.NewConsumer(brokers, "sms-requests", "sms-store-group", svc)
	consumer.Start(ctx)
	defer func() {
		if err := consumer.Close(); err != nil {
			log.Printf("consumer close error: %v", err)
		}
	}()

	// HTTP server
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/user/", handler.GetUserMessages)

	server := &http.Server{
		Addr:         ":8081",
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	// run server
	go func() {
		log.Println("SMS Store running on :8081")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	// wait for signal
	<-sigs
	log.Println("shutdown initiated")

	// cancel consumer loop
	cancel()

	// shutdown server (allow requests to finish)
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("server shutdown error: %v", err)
	}

	log.Println("shutdown complete")
}
