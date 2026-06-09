package config

import (
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Port                 string
	DatabaseURL          string
	JWTAccessSecret      string
	ServiceKey           string
	KafkaBrokers         []string
	BarcodeRetentionDays int
	FailedRetentionDays  int
	FreeEditsLimit       int
}

func Load() Config {
	port := os.Getenv("PORT")
	if port == "" {
		port = "6001"
	}

	dbURL := os.Getenv("DATABASE_URL")
	// Fallback на дефолт в dev окружении если не задано
	if dbURL == "" {
		dbURL = "postgres://postgres:postgres@localhost:5432/history?sslmode=disable"
	}

	jwtSecret := os.Getenv("JWT_ACCESS_SECRET")
	serviceKey := os.Getenv("SERVICE_KEY")
	if serviceKey == "" {
		serviceKey = "default-service-key-12345"
	}

	brokersStr := os.Getenv("KAFKA_BROKERS")
	var brokers []string
	if brokersStr != "" {
		brokers = strings.Split(brokersStr, ",")
	} else {
		brokers = []string{"localhost:9092"}
	}

	barcodeRetention := getEnvInt("BARCODE_RETENTION_DAYS", 90) // (п.7.4 ТЗ)
	failedRetention := getEnvInt("FAILED_RETENTION_DAYS", 30) // (п.7.4 ТЗ)
	freeEditsLimit := getEnvInt("FREE_EDITS_LIMIT", 1) // (п.7.5.1 ТЗ)

	return Config{
		Port:                 port,
		DatabaseURL:          dbURL,
		JWTAccessSecret:      jwtSecret,
		ServiceKey:           serviceKey,
		KafkaBrokers:         brokers,
		BarcodeRetentionDays: barcodeRetention,
		FailedRetentionDays:  failedRetention,
		FreeEditsLimit:       freeEditsLimit,
	}
}

func getEnvInt(key string, defaultVal int) int {
	valStr := os.Getenv(key)
	if valStr == "" {
		return defaultVal
	}
	val, err := strconv.Atoi(valStr)
	if err != nil {
		return defaultVal
	}
	return val
}
