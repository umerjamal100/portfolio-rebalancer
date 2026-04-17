// Command api is the Portfolio Rebalancer HTTP + Kafka consumer entrypoint.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"portfolio-rebalancer/internal/handlers"
	kafkapkg "portfolio-rebalancer/internal/kafka"
	"portfolio-rebalancer/internal/storage"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	esURL := envOrDefault("ELASTICSEARCH_URL", "http://localhost:9200")
	kafkaBroker := envOrDefault("KAFKA_BROKER", "localhost:9092")
	kafkaTopic := envOrDefault("KAFKA_TOPIC", "rebalance")
	dlqTopic := envOrDefault("KAFKA_DLQ_TOPIC", kafkaTopic+".DLQ")
	groupID := envOrDefault("KAFKA_GROUP_ID", "rebalance-workers")
	httpAddr := envOrDefault("HTTP_ADDR", ":8080")

	store, err := storage.NewESStore(ctx, esURL)
	if err != nil {
		log.Fatalf("elasticsearch init: %v", err)
	}
	if err := store.EnsureIndices(ctx); err != nil {
		log.Fatalf("ensure indices: %v", err)
	}

	if err := kafkapkg.WaitForBroker(ctx, kafkaBroker); err != nil {
		log.Fatalf("kafka init: %v", err)
	}
	if err := kafkapkg.EnsureTopics(ctx, kafkaBroker, kafkaTopic, dlqTopic); err != nil {
		log.Fatalf("ensure topics: %v", err)
	}
	publisher := kafkapkg.NewPublisher(kafkaBroker, kafkaTopic)
	defer publisher.Close()

	consumer := kafkapkg.NewConsumer(kafkapkg.ConsumerConfig{
		Broker:   kafkaBroker,
		Topic:    kafkaTopic,
		DLQTopic: dlqTopic,
		GroupID:  groupID,
		Store:    store,
	})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := consumer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("consumer exited with error: %v", err)
		}
	}()

	srv := handlers.NewServer(store, publisher)
	mux := http.NewServeMux()
	srv.Routes(mux)

	httpServer := &http.Server{
		Addr:              httpAddr,
		Handler:           loggingMiddleware(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("HTTP server listening on %s", httpAddr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	wg.Wait()
	log.Println("bye")
}

func envOrDefault(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

// loggingMiddleware logs each request's method, path, status and latency.
// It's tiny on purpose - we want observability without a framework.
func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		lrw := &loggingResponseWriter{ResponseWriter: w, status: 200}
		next.ServeHTTP(lrw, r)
		log.Printf("%s %s %d %s", r.Method, r.URL.Path, lrw.status, time.Since(start))
	})
}

type loggingResponseWriter struct {
	http.ResponseWriter
	status int
}

func (l *loggingResponseWriter) WriteHeader(status int) {
	l.status = status
	l.ResponseWriter.WriteHeader(status)
}
