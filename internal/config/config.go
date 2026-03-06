package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	Kafka        KafkaConfig
	Dispatcher   DispatcherConfig
	OffsetStore  OffsetStoreConfig
	ServerPort   int
}

type KafkaConfig struct {
	Brokers       string
	GroupID       string
	Topics        []string
	AutoOffsetReset string
}

type DispatcherConfig struct {
	Type          string // "grpc" or "webhook"
	TargetURL     string
	Timeout       time.Duration
	RetryCount    int
	BatchSize     int
	BatchTimeout  time.Duration
}

type OffsetStoreConfig struct {
	Type          string // "postgres" or "kafka"
	DSN           string
}

func Load() (*Config, error) {
	// Default configuration
	cfg := &Config{
		Kafka: KafkaConfig{
			Brokers: getEnv("KAFKA_BROKERS", "localhost:9092"),
			GroupID: getEnv("KAFKA_GROUP_ID", "tributary-consumer-proxy"),
			AutoOffsetReset: getEnv("KAFKA_AUTO_OFFSET_RESET", "earliest"),
		},
		Dispatcher: DispatcherConfig{
			Type:         getEnv("DISPATCHER_TYPE", "grpc"),
			TargetURL:    getEnv("DISPATCHER_TARGET_URL", "localhost:50051"),
			Timeout:      getDurationEnv("DISPATCHER_TIMEOUT", 30*time.Second),
			RetryCount:   getIntEnv("DISPATCHER_RETRY_COUNT", 3),
			BatchSize:    getIntEnv("DISPATCHER_BATCH_SIZE", 100),
			BatchTimeout: getDurationEnv("DISPATCHER_BATCH_TIMEOUT", 10*time.Second),
		},
		OffsetStore: OffsetStoreConfig{
			Type: getEnv("OFFSET_STORE_TYPE", "kafka"),
			DSN:  getEnv("OFFSET_STORE_DSN", ""),
		},
		ServerPort: getIntEnv("SERVER_PORT", 8081),
	}

	return cfg, nil
}

func getEnv(key, defaultValue string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return defaultValue
}

func getIntEnv(key string, defaultValue int) int {
	if value, exists := os.LookupEnv(key); exists {
		if intVal, err := strconv.Atoi(value); err == nil {
			return intVal
		}
	}
	return defaultValue
}

func getDurationEnv(key string, defaultValue time.Duration) time.Duration {
	if value, exists := os.LookupEnv(key); exists {
		if durationVal, err := time.ParseDuration(value); err == nil {
			return durationVal
		}
	}
	return defaultValue
}
