package config

import (
	"os"
	"strings"
)

type Config struct {
	Brokers             []string
	ClickHouseURL       string
	ClickHouseDatabase  string
	ClickHouseUser      string
	ClickHousePassword  string
	APIAddr             string
	ConsumerMetricsAddr string
}

func Load() Config {
	password, set := os.LookupEnv("CLICKHOUSE_PASSWORD")
	if !set {
		password = "analytics-local"
	}
	brokers := strings.FieldsFunc(value("KAFKA_BROKERS", "127.0.0.1:19092"), func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t'
	})
	return Config{
		Brokers:             brokers,
		ClickHouseURL:       value("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
		ClickHouseDatabase:  value("CLICKHOUSE_DATABASE", "event_analytics"),
		ClickHouseUser:      value("CLICKHOUSE_USER", "analytics"),
		ClickHousePassword:  password,
		APIAddr:             value("API_ADDR", "127.0.0.1:18080"),
		ConsumerMetricsAddr: value("CONSUMER_METRICS_ADDR", "127.0.0.1:9091"),
	}
}

func value(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
