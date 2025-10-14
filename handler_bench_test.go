package main

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkHandler(b *testing.B) {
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

	defer func() {
		cancel()
		handler.drainBuffers()
		wg.Wait()
	}()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			body := []byte(`{"test": "data"}`)
			req := httptest.NewRequest("POST", "/", bytes.NewReader(body))

			if rand.Intn(10) == 0 {
				req.Header.Set("X-Priority", "high")
			}

			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)

			if rr.Code != http.StatusAccepted {
				b.Errorf("Expected status %d, got %d", http.StatusAccepted, rr.Code)
			}
		}
	})
}

func BenchmarkHandlerHighLoad(b *testing.B) {
	configs := []struct {
		name   string
		config Config
	}{
		{
			name: "SmallBuffer",
			config: Config{
				BufferSize:      10,
				WorkerCount:     2,
				HighPriorityBuf: 2,
				LowPriorityBuf:  8,
			},
		},
		{
			name: "LargeBuffer",
			config: Config{
				BufferSize:      1000,
				WorkerCount:     50,
				HighPriorityBuf: 200,
				LowPriorityBuf:  800,
			},
		},
		{
			name: "Balanced",
			config: Config{
				BufferSize:      100,
				WorkerCount:     10,
				HighPriorityBuf: 20,
				LowPriorityBuf:  80,
			},
		},
	}

	for _, cfg := range configs {
		b.Run(cfg.name, func(b *testing.B) {
			handler := NewHandler(cfg.config)

			ctx, cancel := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			handler.startWorkers(ctx, &wg)

			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					body := make([]byte, 512)
					req := httptest.NewRequest("POST", "/", bytes.NewReader(body))

					if rand.Intn(5) == 0 {
						req.Header.Set("X-Priority", "high")
					}

					rr := httptest.NewRecorder()
					handler.ServeHTTP(rr, req)
				}
			})

			b.StopTimer()
			cancel()
			handler.drainBuffers()
			wg.Wait()
		})
	}
}

func BenchmarkHandlerMixedSizes(b *testing.B) {
	handler := NewHandler(Config{
		BufferSize:      1000,
		WorkerCount:     50,
		HighPriorityBuf: 200,
		LowPriorityBuf:  800,
	})

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	handler.startWorkers(ctx, &wg)
	defer func() {
		cancel()
		handler.drainBuffers()
		wg.Wait()
	}()

	sizes := []int{64, 512, 2048, 8192}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			size := sizes[i%len(sizes)]
			body := make([]byte, size)

			req := httptest.NewRequest("POST", "/", bytes.NewReader(body))
			if size < 1024 {
				req.Header.Set("X-Priority", "high")
			}

			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
			i++
		}
	})
}

func BenchmarkHandlerPriority(b *testing.B) {
	handler := NewHandler(Config{
		BufferSize:      50,
		WorkerCount:     5,
		HighPriorityBuf: 10,
		LowPriorityBuf:  40,
	})

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	handler.startWorkers(ctx, &wg)
	defer func() {
		cancel()
		handler.drainBuffers()
		wg.Wait()
	}()

	b.Run("HighPriority", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			body := make([]byte, 100)
			req := httptest.NewRequest("POST", "/", bytes.NewReader(body))
			req.Header.Set("X-Priority", "high")

			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
		}
	})

	b.Run("LowPriority", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			body := make([]byte, 2048)
			req := httptest.NewRequest("POST", "/", bytes.NewReader(body))

			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
		}
	})
}

func TestHandlerMetrics(t *testing.T) {
	handler := NewHandler(Config{
		BufferSize:      1000,
		WorkerCount:     50,
		HighPriorityBuf: 200,
		LowPriorityBuf:  800,
	})

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	handler.startWorkers(ctx, &wg)

	requests := 1000
	var wgReq sync.WaitGroup

	for i := 0; i < requests; i++ {
		wgReq.Add(1)
		go func(i int) {
			defer wgReq.Done()
			body := make([]byte, 50)
			req := httptest.NewRequest("POST", "/", bytes.NewReader(body))

			if i%10 == 0 {
				req.Header.Set("X-Priority", "high")
			}

			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
		}(i)
	}

	wgReq.Wait()

	for len(handler.highPriority) > 0 || len(handler.lowPriority) > 0 {
		time.Sleep(100 * time.Millisecond)
	}

	time.Sleep(1 * time.Second)

	cancel()
	wg.Wait()

	received := atomic.LoadInt64(&handler.metrics.received)
	processed := atomic.LoadInt64(&handler.metrics.processed)
	dropped := atomic.LoadInt64(&handler.metrics.dropped)
	errors := atomic.LoadInt64(&handler.metrics.errors)

	fmt.Printf("Metrics: received=%d, processed=%d, dropped=%d, errors=%d\n",
		received, processed, dropped, errors)

	if processed+dropped+errors != received {
		t.Errorf("Metrics inconsistency: processed(%d) + dropped(%d) + errors(%d) != received(%d)",
			processed, dropped, errors, received)
	}
}
