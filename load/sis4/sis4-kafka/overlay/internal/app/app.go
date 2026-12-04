package app

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"pastebin/internal/analytics"
	"pastebin/internal/metrics"
	"strings"
	"syscall"
	"time"

	pb "pastebin/gen"
	grpchandler "pastebin/internal/handlers/gRPC"
	"pastebin/internal/handlers/rest"
	rediscache "pastebin/internal/redis"
	"pastebin/internal/repository"
	"pastebin/internal/service"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

func Run() {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Println("DATABASE_URL environment variable not set")
		return
	}

	baseURL := strings.TrimRight(os.Getenv("PUBLIC_BASE_URL"), "/")
	if baseURL == "" {
		baseURL = "http://localhost:8080"
	}

	redisHost := os.Getenv("REDIS_HOST")
	if redisHost == "" {
		redisHost = "localhost"
	}

	redisPort := os.Getenv("REDIS_PORT")
	if redisPort == "" {
		redisPort = "6379"
	}

	// PostgreSQL
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		log.Println("Invalid database configuration")
		return
	}

	if os.Getenv("DB_POOL_SIZE") == "10" {
		config.MaxConns = 10
	} else {
		config.MaxConns = 50
	}
	log.Printf("Primary pool MaxConns=%d", config.MaxConns)

	connectCtx, cancelConnect := context.WithTimeout(context.Background(), 5*time.Second)

	pool, err := pgxpool.NewWithConfig(connectCtx, config)
	if err != nil {
		cancelConnect()
		log.Println("Cannot create PostgreSQL pool")
		return
	}
	defer pool.Close()

	err = pool.Ping(connectCtx)
	cancelConnect()

	if err != nil {
		log.Println("Cannot connect to PostgreSQL")
		return
	}

	log.Println("Connected to PostgreSQL")

	readPool := pool

	if readURL := os.Getenv("READ_DATABASE_URL"); readURL != "" {
		readConfig, err := pgxpool.ParseConfig(readURL)
		if err != nil {
			log.Printf("Invalid replica configuration: %v", err)
			return
		}

		readConfig.MaxConns = 20
		readConfig.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"

		readCtx, cancelRead := context.WithTimeout(context.Background(), 5*time.Second)
		replicaPool, err := pgxpool.NewWithConfig(readCtx, readConfig)
		if err != nil {
			cancelRead()
			log.Printf("Cannot create replica pool: %v", err)
			return
		}
		defer replicaPool.Close()

		err = replicaPool.Ping(readCtx)
		cancelRead()
		if err != nil {
			log.Printf("Cannot connect to replica: %v", err)
			return
		}

		readPool = replicaPool
		log.Println("Connected to PostgreSQL read replica")
	}

	// Redis
	var cache service.Cache

	if os.Getenv("CACHE_ENABLED") != "false" {
		redisClient, err := rediscache.NewRedisClient(redisHost, redisPort)
		if err != nil {
			log.Printf("Redis unavailable, using PostgreSQL: %v", err)
		} else {
			defer redisClient.Close()
			cache = rediscache.NewRedisCache(redisClient)
			log.Println("Connected to Redis")
		}
	} else {
		log.Println("Cache disabled: reading directly from PostgreSQL")
	}

	repo := repository.NewRepository(pool, readPool)
	svc := service.NewService(repo, cache)
	viewMode := os.Getenv("VIEW_MODE")
	switch viewMode {
	case "", "off":
		log.Println("View analytics disabled")
	case "sync":
		svc = analytics.Track(svc, &analytics.Store{Pool: pool}, "sync")
		log.Println("View analytics: synchronous PostgreSQL")
	case "kafka":
		brokers := os.Getenv("KAFKA_BROKERS")
		if brokers == "" {
			brokers = "kafka:9092"
		}
		topic := os.Getenv("KAFKA_TOPIC")
		if topic == "" {
			topic = "paste.views.v1"
		}
		writer := analytics.NewWriter(strings.Split(brokers, ","), topic)
		defer writer.Close()
		svc = analytics.Track(svc, &analytics.Producer{Writer: writer}, "kafka")
		log.Println("View analytics: Kafka; best-effort submission, idempotent consumer")
	default:
		log.Printf("Invalid VIEW_MODE: %s", viewMode)
		return
	}

	// REST
	restHandler := rest.NewHandler(svc, baseURL)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/pastes", metrics.HTTP("create", restHandler.CreatePaste))
	mux.HandleFunc("GET /api/v1/pastes/{code}", metrics.HTTP("get", restHandler.GetPaste))
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := pool.Ping(ctx); err != nil {
			http.Error(w, "primary unavailable", 503)
			return
		}
		if readPool != pool {
			if err := readPool.Ping(ctx); err != nil {
				http.Error(w, "read database unavailable", 503)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	})

	httpServer := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	var grpcServer *grpc.Server
	var grpcListener net.Listener
	if os.Getenv("GRPC_ENABLED") != "false" {
		grpcHandler := grpchandler.NewGrpcHandler(svc, baseURL)
		grpcServer = grpc.NewServer(grpc.UnaryInterceptor(metrics.UnaryServerInterceptor))
		pb.RegisterPasteServiceServer(grpcServer, grpcHandler)
		grpcListener, err = net.Listen("tcp", ":9090")
		if err != nil {
			log.Printf("Cannot listen on gRPC port: %v", err)
			return
		}
		defer grpcListener.Close()
	} else {
		log.Println("gRPC disabled")
	}

	stopCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serverErrors := make(chan error, 2)

	go func() {
		log.Println("Starting HTTP server on :8080")
		serverErrors <- httpServer.ListenAndServe()
	}()

	if grpcServer != nil {
		go func() {
			log.Println("Starting gRPC server on :9090")
			serverErrors <- grpcServer.Serve(grpcListener)
		}()
	}

	select {
	case <-stopCtx.Done():
		log.Println("Shutdown requested")

	case err := <-serverErrors:
		if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, grpc.ErrServerStopped) {
			log.Printf("Server stopped: %v", err)
		}
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()

	grpcStopped := make(chan struct{})

	go func() {
		if grpcServer != nil {
			grpcServer.GracefulStop()
		}
		close(grpcStopped)
	}()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP shutdown failed: %v", err)
		_ = httpServer.Close()
	}

	select {
	case <-grpcStopped:
	case <-shutdownCtx.Done():
		if grpcServer != nil {
			grpcServer.Stop()
		}
		<-grpcStopped
	}

	log.Println("Servers stopped")
}
