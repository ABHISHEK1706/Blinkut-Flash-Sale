package main

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

//go:embed schema.sql
var schema string

type app struct {
	db                                     *pgxpool.Pool
	bus                                    *redis.Client
	role, tokenKey, serviceKey, webhookKey string
	inventoryURL, checkoutURL              string
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("process_stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	role := env("ROLE", "gateway")
	if len(os.Args) > 1 {
		role = os.Args[1]
	}
	if dir := os.Getenv("LOG_DIR"); dir != "" {
		file, err := os.OpenFile(filepath.Join(dir, role+".jsonl"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0640)
		if err != nil {
			return err
		}
		defer file.Close()
		slog.SetDefault(slog.New(slog.NewJSONHandler(io.MultiWriter(os.Stdout, file), nil)))
	}
	a := &app{role: role, tokenKey: os.Getenv("TOKEN_SECRET"), serviceKey: os.Getenv("SERVICE_SECRET"),
		webhookKey: os.Getenv("WEBHOOK_SECRET"), inventoryURL: env("INVENTORY_URL", "http://inventory:8080"),
		checkoutURL: env("CHECKOUT_URL", "http://checkout:8080")}
	switch role {
	case "inventory", "checkout", "catalog", "relay", "payment", "notification", "migrate", "replay-catalog", "replay-dead-letter", "demo-seed", "replay-broker":
		config, err := pgxpool.ParseConfig(env("DATABASE_URL", "postgres://blinkut:blinkut@postgres:5432/blinkut?sslmode=disable"))
		if err != nil {
			return err
		}
		config.MaxConns = int32(number("DB_POOL_SIZE", 20))
		config.ConnConfig.RuntimeParams["application_name"] = "blinkut_" + role
		config.ConnConfig.RuntimeParams["statement_timeout"] = "3500"
		a.db, err = pgxpool.NewWithConfig(ctx, config)
		if err != nil {
			return err
		}
		defer a.db.Close()
		if err = a.db.Ping(ctx); err != nil {
			return err
		}
	}
	switch role {
	case "relay", "catalog", "payment", "notification", "replay-dead-letter", "replay-broker":
		opt, err := redis.ParseURL(env("REDIS_URL", "redis://redis:6379/0"))
		if err != nil {
			return err
		}
		a.bus = redis.NewClient(opt)
		defer a.bus.Close()
	}
	switch role {
	case "migrate":
		_, err := a.db.Exec(ctx, schema)
		return err
	case "replay-catalog":
		return a.replayCatalog(ctx)
	case "demo-seed":
		return a.seedDemo(ctx)
	case "replay-broker":
		var from int64
		if len(os.Args) > 2 {
			var err error
			if from, err = strconv.ParseInt(os.Args[2], 10, 64); err != nil || from < 0 {
				return errors.New("usage: blinkut replay-broker [FROM_OUTBOX_ID]")
			}
		}
		return a.replayBroker(ctx, from)
	case "replay-dead-letter":
		if len(os.Args) != 4 {
			return errors.New("usage: blinkut replay-dead-letter CONSUMER STREAM_ID")
		}
		return a.replayDead(ctx, os.Args[2], os.Args[3])
	case "inventory", "checkout":
		if len(a.tokenKey) < 24 || len(a.serviceKey) < 24 {
			return errors.New("TOKEN_SECRET and SERVICE_SECRET must each be at least 24 characters")
		}
	}
	if (role == "checkout" || role == "payment") && a.webhookKey == "" {
		return errors.New("WEBHOOK_SECRET is required")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		reply(w, 200, map[string]string{"status": "ok", "service": role})
	})
	mux.Handle("GET /metrics", promhttp.Handler())
	switch role {
	case "gateway":
		a.gateway(mux)
	case "inventory":
		a.inventory(ctx, mux)
	case "checkout":
		a.checkout(ctx, mux)
	case "catalog":
		a.catalog(ctx, mux)
	case "relay":
		go a.relay(ctx)
	case "payment":
		a.payment(ctx)
	case "notification":
		go a.consume(ctx, "notification", a.notify)
	default:
		return fmt.Errorf("unknown role %q", role)
	}
	server := &http.Server{Addr: env("LISTEN_ADDR", ":8080"), Handler: a.instrument(mux), ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout: 6 * time.Second, WriteTimeout: 8 * time.Second, IdleTimeout: 45 * time.Second, MaxHeaderBytes: 16 << 10}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	slog.Info("service_started", "service", role, "address", server.Addr)
	err := server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
