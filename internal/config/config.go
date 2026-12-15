package config

import (
	"fmt"
	"os"
	"strconv"
)

type Config struct {
	Address     string
	DatasetURL  string
	WorkerCount int
	DatasetPath string
}

func Load() (*Config, error) {
	workerCount, err := getEnvInt("WORKER_COUNT", 4)
	if err != nil {
		return nil, fmt.Errorf("invalid WORKER_COUNT: %w", err)
	}

	if workerCount < 1 {
		return nil, fmt.Errorf("WORKER_COUNT must be greater than 0")
	}

	cfg := &Config{
		Address: getEnv("SERVER_ADDRESS", ":8080"),
		DatasetURL: getEnv(
			"DATASET_URL",
			"https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz",
		),
		WorkerCount: workerCount,
		DatasetPath: getEnv("DATASET_PATH", "./data/enron_mail.tar.gz"),
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	return value
}

func getEnvInt(key string, fallback int) (int, error) {
	value := os.Getenv(key)
	if value == "" {
		return fallback, nil
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", key, err)
	}

	return parsed, nil
}
