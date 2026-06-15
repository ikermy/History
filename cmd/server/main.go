package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ikermy/history/internal/adapters/kafka"
	"github.com/ikermy/history/internal/adapters/postgres"
	"github.com/ikermy/history/internal/config"
	transport "github.com/ikermy/history/internal/transport/http"
	"github.com/ikermy/history/internal/usecase"
)

// @title History Service API
// @version 1.0
// @description API for history of generated barcodes.
// @host localhost:8083
// @BasePath /api

func main() {
	log.Println("history service: launching startup sequence...")

	// 1. Загрузка конфигурации
	cfg := config.Load()

	// Главный контекст для сигнализации процессам
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 2. Подключение к БД PostgreSQL
	db, err := postgres.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("history service fatal: failed to connect to database: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			log.Printf("warn: failed to close database connection: %v", err)
		}
	}()

	// 3. Инициализация репозиториев
	itemRepo := postgres.NewItemRepository(db.Conn())
	batchRepo := postgres.NewBatchHistoryRepository(db.Conn())
	failedRepo := postgres.NewFailedGenerationRepository(db.Conn())
	dlqRepo := postgres.NewDLQRepository(db.Conn())

	// 4. Инициализация Kafka адаптеров
	kafkaPublisher := kafka.NewPublisher(cfg.KafkaBrokers)
	defer func() {
		if err := kafkaPublisher.Close(); err != nil {
			log.Printf("warn: failed to close kafka publisher: %v", err)
		}
	}()

	kafkaConsumer := kafka.NewConsumer(cfg.KafkaBrokers, itemRepo, batchRepo, dlqRepo, kafkaPublisher, cfg.FreeEditsLimit)
	defer kafkaConsumer.Close()

	// Запуск консьюминга в фоне
	kafkaConsumer.Start(ctx)

	// 5. Инициализация и запуск Cleanup Cron-службы в фоне
	cleanupService := usecase.NewCleanupService(itemRepo, cfg.BarcodeRetentionDays, cfg.FailedRetentionDays)
	go cleanupService.Start(ctx)

	// (п.13.6 ТЗ): DLQ Monitor
	dlqMonitor := usecase.NewDLQMonitor(dlqRepo)
	go dlqMonitor.Start(ctx)

	// 6. Инициализация и запуск UseCase и HTTP слоев
	historyUC := usecase.NewHistoryUseCase(itemRepo, batchRepo, failedRepo, dlqRepo, kafkaPublisher, cfg.FreeEditsLimit)
	httpHandler := transport.NewHandler(historyUC, db.Conn())
	httpServer := transport.NewServer(cfg, httpHandler)

	// Запуск HTTP Сервера
	go func() {
		if err := httpServer.Start(); err != nil {
			log.Fatalf("history service fatal: HTTP server failed: %v", err)
		}
	}()

	log.Println("history service: startup complete, running fully operational")

	// 7. Ожидание сигналов завершения работы (Graceful Shutdown)
	stopChan := make(chan os.Signal, 1)
	signal.Notify(stopChan, os.Interrupt, syscall.SIGTERM)

	sig := <-stopChan
	log.Printf("history service: received signal %v. initiating graceful shutdown...", sig)

	// Даем 10 секунд на плавный стоп всех горутин и освобождение ресурсов
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	// Будем останавливать горутины и закрывать сервер
	cancel() // Отменяет ctx, прекращая работу Kafka consumer и Cleanup

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("error: http server shutdown failed: %v", err)
	}

	log.Println("history service: graceful shutdown successful, signing off.")
}
