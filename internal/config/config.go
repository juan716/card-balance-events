// Package config reads the service configuration from the environment.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"

	"saldo-tarjetas/internal/ledger"
)

// DefaultPort is used when PORT is not set.
const DefaultPort = 8080

// Config is the service configuration.
type Config struct {
	DatabaseURL string     // DATABASE_URL (required); secret, never logged
	Port        int        // PORT, default 8080
	MaxAmount   int64      // MAX_AMOUNT, per-event cap in whole COP
	LogLevel    slog.Level // LOG_LEVEL: debug, info, warn or error
}

// Addr is the listen address for the HTTP server.
func (c Config) Addr() string { return ":" + strconv.Itoa(c.Port) }

// LogValue keeps DATABASE_URL out of the logs even if a Config is logged.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int("port", c.Port),
		slog.String("log_level", c.LogLevel.String()),
	)
}

// Load reads the configuration from the process environment.
func Load() (Config, error) { return LoadFrom(os.Getenv) }

// LoadFrom reads the configuration through getenv, so tests need no real
// environment. Error messages name the variable but never echo DATABASE_URL.
func LoadFrom(getenv func(string) string) (Config, error) {
	cfg := Config{
		DatabaseURL: strings.TrimSpace(getenv("DATABASE_URL")),
		Port:        DefaultPort,
		MaxAmount:   ledger.DefaultMaxAmount,
		LogLevel:    slog.LevelInfo,
	}
	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("config: DATABASE_URL is required")
	}

	if v := strings.TrimSpace(getenv("PORT")); v != "" {
		port, err := strconv.Atoi(v)
		if err != nil {
			return Config{}, fmt.Errorf("config: PORT: %w", err)
		}
		if port < 1 || port > 65535 {
			return Config{}, fmt.Errorf("config: PORT %d out of range 1-65535", port)
		}
		cfg.Port = port
	}

	if v := strings.TrimSpace(getenv("MAX_AMOUNT")); v != "" {
		max, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return Config{}, fmt.Errorf("config: MAX_AMOUNT: %w", err)
		}
		if max <= 0 {
			return Config{}, errors.New("config: MAX_AMOUNT must be positive")
		}
		cfg.MaxAmount = max
	}

	if v := strings.TrimSpace(getenv("LOG_LEVEL")); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			return Config{}, fmt.Errorf("config: LOG_LEVEL: %w", err)
		}
	}
	return cfg, nil
}
