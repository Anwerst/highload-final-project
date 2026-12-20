package main

import (
	"context"
	"encoding/json"
	"log"
	"math"
	"net/http"
	_ "net/http/pprof"
	"os"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

const (
	WindowSize       = 50
	AnomalyThreshold = 2.0
	ChannelBuffer    = 10000
)

type MetricEvent struct {
	Timestamp int64   `json:"timestamp"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
}

type AnalyticsResult struct {
	CurrentRPS     float64 `json:"current_rps"`
	PredictedRPS   float64 `json:"predicted_rps"`
	ZScore         float64 `json:"z_score"`
	IsAnomaly      bool    `json:"is_anomaly"`
	WindowCount    int     `json:"window_count"`
	ProcessedTotal uint64  `json:"processed_total"`
}

var (
	reqTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "service_http_requests_total",
			Help: "Total HTTP requests processed",
		},
		[]string{"endpoint", "status"},
	)
	reqDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "service_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25},
		},
		[]string{"endpoint"},
	)
	anomalyCounter = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "service_anomalies_detected_total",
			Help: "Total number of statistical anomalies detected (Z-score > 2)",
		},
	)
	predictedRPSGauge = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "service_predicted_rps",
			Help: "Rolling average predicted RPS",
		},
	)
)

type AnalyticsEngine struct {
	mu          sync.RWMutex
	window      []float64
	lastResult  AnalyticsResult
	totalEvents uint64
	eventChan   chan MetricEvent
	rdb         *redis.Client
}

func NewAnalyticsEngine(redisAddr string) *AnalyticsEngine {
	rdb := redis.NewClient(&redis.Options{
		Addr:         redisAddr,
		PoolSize:     50,
		MinIdleConns: 10,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Printf("Warning: Redis not reachable at %s (%v), running with in-memory fallback", redisAddr, err)
	}

	engine := &AnalyticsEngine{
		window:    make([]float64, 0, WindowSize),
		eventChan: make(chan MetricEvent, ChannelBuffer),
		rdb:       rdb,
	}

	for i := 0; i < 4; i++ {
		go engine.worker()
	}

	return engine
}

func (e *AnalyticsEngine) worker() {
	for event := range e.eventChan {
		e.processEvent(event)
	}
}

func (e *AnalyticsEngine) processEvent(event MetricEvent) {
	e.mu.Lock()
	e.totalEvents++

	if len(e.window) >= WindowSize {
		e.window = append(e.window[1:], event.RPS)
	} else {
		e.window = append(e.window, event.RPS)
	}

	mean, stdDev := calculateStats(e.window)
	var zScore float64
	if stdDev > 0 {
		zScore = math.Abs(event.RPS-mean) / stdDev
	}

	isAnomaly := len(e.window) >= 10 && zScore > AnomalyThreshold
	if isAnomaly {
		anomalyCounter.Inc()
	}
	predictedRPSGauge.Set(mean)

	res := AnalyticsResult{
		CurrentRPS:     event.RPS,
		PredictedRPS:   math.Round(mean*100) / 100,
		ZScore:         math.Round(zScore*100) / 100,
		IsAnomaly:      isAnomaly,
		WindowCount:    len(e.window),
		ProcessedTotal: e.totalEvents,
	}
	e.lastResult = res
	e.mu.Unlock()

	if e.totalEvents%10 == 0 && e.rdb != nil {
		go func(r AnalyticsResult) {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			if payload, err := json.Marshal(r); err == nil {
				_ = e.rdb.Set(ctx, "latest_analytics", payload, 5*time.Minute).Err()
			}
		}(res)
	}
}

func calculateStats(data []float64) (mean float64, stdDev float64) {
	n := float64(len(data))
	if n == 0 {
		return 0, 0
	}
	var sum float64
	for _, v := range data {
		sum += v
	}
	mean = sum / n

	var varianceSum float64
	for _, v := range data {
		diff := v - mean
		varianceSum += diff * diff
	}
	stdDev = math.Sqrt(varianceSum / n)
	return mean, stdDev
}

func (e *AnalyticsEngine) handleIngest(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if r.Method != http.MethodPost {
		reqTotal.WithLabelValues("/ingest", "405").Inc()
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var event MetricEvent
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		reqTotal.WithLabelValues("/ingest", "400").Inc()
		http.Error(w, "Invalid JSON payload", http.StatusBadRequest)
		return
	}
	if event.Timestamp == 0 {
		event.Timestamp = time.Now().Unix()
	}

	select {
	case e.eventChan <- event:
		reqTotal.WithLabelValues("/ingest", "202").Inc()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"queued"}`))
	default:
		reqTotal.WithLabelValues("/ingest", "503").Inc()
		http.Error(w, "Queue full", http.StatusServiceUnavailable)
	}

	reqDuration.WithLabelValues("/ingest").Observe(time.Since(start).Seconds())
}

func (e *AnalyticsEngine) handleAnalyze(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	w.Header().Set("Content-Type", "application/json")

	if e.rdb != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 50*time.Millisecond)
		cached, err := e.rdb.Get(ctx, "latest_analytics").Result()
		cancel()
		if err == nil && cached != "" {
			reqTotal.WithLabelValues("/analyze", "200").Inc()
			reqDuration.WithLabelValues("/analyze").Observe(time.Since(start).Seconds())
			_, _ = w.Write([]byte(cached))
			return
		}
	}

	e.mu.RLock()
	res := e.lastResult
	e.mu.RUnlock()

	reqTotal.WithLabelValues("/analyze", "200").Inc()
	reqDuration.WithLabelValues("/analyze").Observe(time.Since(start).Seconds())
	_ = json.NewEncoder(w).Encode(res)
}

func main() {
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "redis-master:6379"
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	engine := NewAnalyticsEngine(redisAddr)

	mux := http.NewServeMux()
	mux.HandleFunc("/ingest", engine.handleIngest)
	mux.HandleFunc("/analyze", engine.handleAnalyze)
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})
	mux.Handle("/metrics", promhttp.Handler())

	mux.Handle("/debug/pprof/", http.DefaultServeMux)

	server := &http.Server{
		Addr:         ":" + port,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	log.Printf("Starting High-Load AI Analytics Service on :%s (Redis: %s)", port, redisAddr)
	if err := server.ListenAndServe(); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
