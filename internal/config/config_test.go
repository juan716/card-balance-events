package config_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"saldo-tarjetas/internal/config"
	"saldo-tarjetas/internal/ledger"
)

const secretURL = "postgres://saldo_user:s3cr3t-p4ss@db.internal:5432/saldo?sslmode=require"

// env builds an injectable getenv from a map.
func env(vars map[string]string) func(string) string {
	return func(key string) string { return vars[key] }
}

func TestLoadFrom_Defaults(t *testing.T) {
	cfg, err := config.LoadFrom(env(map[string]string{"DATABASE_URL": secretURL}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	if cfg.DatabaseURL != secretURL {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.Port != 8080 || config.DefaultPort != 8080 {
		t.Errorf("Port = %d, want 8080", cfg.Port)
	}
	if cfg.MaxAmount != ledger.DefaultMaxAmount {
		t.Errorf("MaxAmount = %d, want %d", cfg.MaxAmount, ledger.DefaultMaxAmount)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %v, want INFO", cfg.LogLevel)
	}
	if cfg.Addr() != ":8080" {
		t.Errorf("Addr = %q, want :8080", cfg.Addr())
	}
}

func TestLoadFrom_Overrides(t *testing.T) {
	cfg, err := config.LoadFrom(env(map[string]string{
		"DATABASE_URL": "  " + secretURL + "\n",
		"PORT":         " 9090 ",
		"MAX_AMOUNT":   " 5000000 ",
		"LOG_LEVEL":    " debug ",
	}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	if cfg.DatabaseURL != secretURL {
		t.Errorf("DatabaseURL = %q, want it trimmed", cfg.DatabaseURL)
	}
	if cfg.Port != 9090 || cfg.Addr() != ":9090" {
		t.Errorf("Port = %d, Addr = %q", cfg.Port, cfg.Addr())
	}
	if cfg.MaxAmount != 5000000 {
		t.Errorf("MaxAmount = %d, want 5000000", cfg.MaxAmount)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %v, want DEBUG", cfg.LogLevel)
	}
}

func TestLoadFrom_LogLevels(t *testing.T) {
	cases := map[string]slog.Level{
		"debug": slog.LevelDebug,
		"info":  slog.LevelInfo,
		"warn":  slog.LevelWarn,
		"error": slog.LevelError,
		"DEBUG": slog.LevelDebug,
		"Warn":  slog.LevelWarn,
		"":      slog.LevelInfo,
		"   ":   slog.LevelInfo,
	}
	for value, want := range cases {
		t.Run(fmt.Sprintf("%q", value), func(t *testing.T) {
			cfg, err := config.LoadFrom(env(map[string]string{"DATABASE_URL": secretURL, "LOG_LEVEL": value}))
			if err != nil {
				t.Fatalf("LoadFrom: %v", err)
			}
			if cfg.LogLevel != want {
				t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, want)
			}
		})
	}
}

func TestLoadFrom_Boundaries(t *testing.T) {
	cases := []struct {
		name string
		vars map[string]string
		port int
		max  int64
	}{
		{"port 1", map[string]string{"PORT": "1"}, 1, ledger.DefaultMaxAmount},
		{"port 65535", map[string]string{"PORT": "65535"}, 65535, ledger.DefaultMaxAmount},
		{"max amount 1", map[string]string{"MAX_AMOUNT": "1"}, 8080, 1},
		{"max amount int64 max", map[string]string{"MAX_AMOUNT": "9223372036854775807"}, 8080, 9223372036854775807},
		{"blank values fall back to defaults", map[string]string{"PORT": " ", "MAX_AMOUNT": ""}, 8080, ledger.DefaultMaxAmount},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.vars["DATABASE_URL"] = secretURL
			cfg, err := config.LoadFrom(env(tc.vars))
			if err != nil {
				t.Fatalf("LoadFrom: %v", err)
			}
			if cfg.Port != tc.port || cfg.MaxAmount != tc.max {
				t.Errorf("Port = %d, MaxAmount = %d; want %d and %d", cfg.Port, cfg.MaxAmount, tc.port, tc.max)
			}
		})
	}
}

func TestLoadFrom_Errors(t *testing.T) {
	cases := []struct {
		name    string
		vars    map[string]string
		mention string // the variable the message must name
	}{
		{"DATABASE_URL missing", map[string]string{}, "DATABASE_URL"},
		{"DATABASE_URL empty", map[string]string{"DATABASE_URL": ""}, "DATABASE_URL"},
		{"DATABASE_URL blank", map[string]string{"DATABASE_URL": "  \t\n"}, "DATABASE_URL"},
		{"DATABASE_URL missing wins over other errors", map[string]string{"PORT": "abc"}, "DATABASE_URL"},

		{"PORT not a number", map[string]string{"DATABASE_URL": secretURL, "PORT": "http"}, "PORT"},
		{"PORT decimal", map[string]string{"DATABASE_URL": secretURL, "PORT": "8080.5"}, "PORT"},
		{"PORT zero", map[string]string{"DATABASE_URL": secretURL, "PORT": "0"}, "PORT"},
		{"PORT negative", map[string]string{"DATABASE_URL": secretURL, "PORT": "-1"}, "PORT"},
		{"PORT too big", map[string]string{"DATABASE_URL": secretURL, "PORT": "65536"}, "PORT"},
		{"PORT overflows int", map[string]string{"DATABASE_URL": secretURL, "PORT": "99999999999999999999"}, "PORT"},
		{"PORT with host", map[string]string{"DATABASE_URL": secretURL, "PORT": ":8080"}, "PORT"},

		{"MAX_AMOUNT not a number", map[string]string{"DATABASE_URL": secretURL, "MAX_AMOUNT": "mucho"}, "MAX_AMOUNT"},
		{"MAX_AMOUNT decimal", map[string]string{"DATABASE_URL": secretURL, "MAX_AMOUNT": "1000.50"}, "MAX_AMOUNT"},
		{"MAX_AMOUNT exponent", map[string]string{"DATABASE_URL": secretURL, "MAX_AMOUNT": "1e9"}, "MAX_AMOUNT"},
		{"MAX_AMOUNT thousands separator", map[string]string{"DATABASE_URL": secretURL, "MAX_AMOUNT": "1.000.000"}, "MAX_AMOUNT"},
		{"MAX_AMOUNT zero", map[string]string{"DATABASE_URL": secretURL, "MAX_AMOUNT": "0"}, "MAX_AMOUNT"},
		{"MAX_AMOUNT negative", map[string]string{"DATABASE_URL": secretURL, "MAX_AMOUNT": "-5"}, "MAX_AMOUNT"},
		{"MAX_AMOUNT overflows int64", map[string]string{"DATABASE_URL": secretURL, "MAX_AMOUNT": "9223372036854775808"}, "MAX_AMOUNT"},

		{"LOG_LEVEL unknown", map[string]string{"DATABASE_URL": secretURL, "LOG_LEVEL": "verbose"}, "LOG_LEVEL"},
		{"LOG_LEVEL number", map[string]string{"DATABASE_URL": secretURL, "LOG_LEVEL": "5"}, "LOG_LEVEL"},
		{"LOG_LEVEL trace", map[string]string{"DATABASE_URL": secretURL, "LOG_LEVEL": "trace"}, "LOG_LEVEL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := config.LoadFrom(env(tc.vars))
			if err == nil {
				t.Fatalf("LoadFrom = %+v, want an error", cfg.LogValue())
			}
			if cfg != (config.Config{}) {
				t.Error("a zero Config must be returned with an error")
			}
			if !strings.Contains(err.Error(), tc.mention) {
				t.Errorf("error %q does not name %s", err, tc.mention)
			}
			if strings.Contains(err.Error(), "s3cr3t") || strings.Contains(err.Error(), "postgres://") {
				t.Errorf("error message exposes DATABASE_URL: %q", err)
			}
		})
	}
}

func TestLoad_ReadsProcessEnvironment(t *testing.T) {
	t.Setenv("DATABASE_URL", secretURL)
	t.Setenv("PORT", "18080")
	t.Setenv("MAX_AMOUNT", "777")
	t.Setenv("LOG_LEVEL", "error")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.DatabaseURL != secretURL || cfg.Port != 18080 || cfg.MaxAmount != 777 || cfg.LogLevel != slog.LevelError {
		t.Errorf("Load = port %d, max %d, level %v", cfg.Port, cfg.MaxAmount, cfg.LogLevel)
	}

	t.Setenv("DATABASE_URL", "")
	if _, err := config.Load(); err == nil {
		t.Error("Load without DATABASE_URL: want an error")
	}
}

func TestConfig_LogValueNeverExposesDatabaseURL(t *testing.T) {
	cfg, err := config.LoadFrom(env(map[string]string{"DATABASE_URL": secretURL, "PORT": "9090", "LOG_LEVEL": "warn"}))
	if err != nil {
		t.Fatal(err)
	}

	handlers := map[string]func(*bytes.Buffer) slog.Handler{
		"json": func(b *bytes.Buffer) slog.Handler {
			return slog.NewJSONHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug})
		},
		"text": func(b *bytes.Buffer) slog.Handler {
			return slog.NewTextHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug})
		},
	}
	for name, newHandler := range handlers {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(newHandler(&buf))
			logger.Info("server", "step", "server", "config", cfg)
			logger.Info("server", slog.Any("config", &cfg))
			logger.With("config", cfg).Debug("server")
			logger.WithGroup("boot").Info("server", "config", cfg)

			out := buf.String()
			for _, secret := range []string{secretURL, "s3cr3t-p4ss", "saldo_user", "db.internal", "postgres://", "sslmode"} {
				if strings.Contains(out, secret) {
					t.Errorf("log output exposes %q:\n%s", secret, out)
				}
			}
			if !strings.Contains(out, "9090") || !strings.Contains(out, "WARN") {
				t.Errorf("log output should still carry port and log level:\n%s", out)
			}
		})
	}

	t.Run("LogValue attributes", func(t *testing.T) {
		v := cfg.LogValue()
		if v.Kind() != slog.KindGroup {
			t.Fatalf("LogValue kind = %v, want a group", v.Kind())
		}
		for _, attr := range v.Group() {
			key := strings.ToLower(attr.Key)
			if strings.Contains(key, "database") || strings.Contains(key, "url") || strings.Contains(key, "dsn") {
				t.Errorf("LogValue has a connection attribute %q", attr.Key)
			}
			if strings.Contains(attr.Value.String(), "s3cr3t") {
				t.Errorf("attribute %q exposes the secret", attr.Key)
			}
		}
	})
}
