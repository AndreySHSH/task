package main

import (
	"context"
	"errors"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type Config struct {
	BufferSize      int
	WorkerCount     int
	Port            string
	ShutdownTimeout time.Duration
	HighPriorityBuf int
	LowPriorityBuf  int
}

type Metrics struct {
	received  int64
	processed int64
	dropped   int64
	errors    int64
}

func (m *Metrics) incReceived()  { atomic.AddInt64(&m.received, 1) }
func (m *Metrics) incProcessed() { atomic.AddInt64(&m.processed, 1) }
func (m *Metrics) incDropped()   { atomic.AddInt64(&m.dropped, 1) }
func (m *Metrics) incErrors()    { atomic.AddInt64(&m.errors, 1) }

type Handler struct {
	highPriority chan []byte
	lowPriority  chan []byte
	config       Config
	metrics      *Metrics
}

func NewHandler(config Config) *Handler {
	return &Handler{
		highPriority: make(chan []byte, config.HighPriorityBuf),
		lowPriority:  make(chan []byte, config.LowPriorityBuf),
		config:       config,
		metrics:      &Metrics{},
	}
}

func (h *Handler) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(rw, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(req.Body)
	if err != nil {
		h.metrics.incErrors()
		http.Error(rw, "Failed to read body", http.StatusBadRequest)
		return
	}
	defer req.Body.Close()

	priority := h.getPriority(req, body)

	if priority == 0 {
		select {
		case h.highPriority <- body:
			h.metrics.incReceived()
			rw.WriteHeader(http.StatusAccepted)
			return
		default:
		}
	}

	select {
	case h.lowPriority <- body:
		h.metrics.incReceived()
		rw.WriteHeader(http.StatusAccepted)
	default:
		if priority == 0 && len(h.lowPriority) > 0 {
			select {
			case <-h.lowPriority:
				h.metrics.incDropped()
			default:
			}

			select {
			case h.lowPriority <- body:
				h.metrics.incReceived()
				rw.WriteHeader(http.StatusAccepted)
				return
			default:
			}
		}
		h.metrics.incDropped()
		http.Error(rw, "Server busy", http.StatusServiceUnavailable)
	}
}

func (h *Handler) getPriority(req *http.Request, body []byte) int {
	if len(body) < 1024 {
		return 0
	}
	if req.Header.Get("X-Priority") == "high" {
		return 0
	}
	return 1
}

func (h *Handler) startWorkers(ctx context.Context, wg *sync.WaitGroup) {
	for i := 0; i < h.config.WorkerCount; i++ {
		wg.Add(1)
		go h.worker(ctx, wg, i)
	}
}

func (h *Handler) worker(ctx context.Context, wg *sync.WaitGroup, id int) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		select {
		case item := <-h.highPriority:
			h.processItem(item, id)
			continue
		default:
		}

		select {
		case item := <-h.lowPriority:
			h.processItem(item, id)
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (h *Handler) processItem(body []byte, workerID int) {
	processingTime := time.Duration(rand.Int31n(15)) * time.Second
	time.Sleep(processingTime)

	if rand.Float32() < 0.05 {
		h.metrics.incErrors()
	} else {
		h.metrics.incProcessed()
	}
}

func (h *Handler) drainBuffers() {
	close(h.highPriority)
	close(h.lowPriority)

	for range h.highPriority {
	}
	for range h.lowPriority {
	}
}

func main() {
	config := Config{
		BufferSize:      100,
		WorkerCount:     10,
		Port:            ":8088",
		ShutdownTimeout: 30 * time.Second,
		HighPriorityBuf: 20,
		LowPriorityBuf:  80,
	}

	handler := NewHandler(config)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	handler.startWorkers(ctx, &wg)

	server := &http.Server{
		Addr:    config.Port,
		Handler: handler,
	}

	go func() {
		log.Printf("Server starting on %s", config.Port)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("Server error: %v", err)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	sig := <-sigChan
	log.Printf("Received signal: %v", sig)

	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), config.ShutdownTimeout)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Server shutdown error: %v", err)
	}

	handler.drainBuffers()
	wg.Wait()

	log.Printf("Final metrics: received=%d processed=%d dropped=%d errors=%d",
		atomic.LoadInt64(&handler.metrics.received),
		atomic.LoadInt64(&handler.metrics.processed),
		atomic.LoadInt64(&handler.metrics.dropped),
		atomic.LoadInt64(&handler.metrics.errors))
}
