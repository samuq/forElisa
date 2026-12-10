package config

import (
    "fmt"
    "os"
    "strconv"
)

type Config struct {
    Address       string
    DatasetURL    string
    WorkerCount   int
    HTTPTimeout   int
}

func Load() (*Config, error) {
    cfg := &Config{
        Address:     getEnv("SERVER_ADDRESS", ":8080"),
        DatasetURL:  getEnv(
            "DATASET_URL",
            "https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz",
        ),
        WorkerCount: getEnvInt("WORKER_COUNT", 4),
        HTTPTimeout: getEnvInt("HTTP_TIMEOUT", 60),
    }

    if cfg.WorkerCount < 1 {
        return nil, fmt.Errorf("WORKER_COUNT must be greater than 0")
    }

    if cfg.HTTPTimeout < 1 {
        return nil, fmt.Errorf("HTTP_TIMEOUT must be greater than 0")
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

func getEnvInt(key string, fallback int) int {
    value := os.Getenv(key)
    if value == "" {
        return fallback
    }

    parsed, err := strconv.Atoi(value)
    if err != nil {
        return fallback
    }

    return parsed
}