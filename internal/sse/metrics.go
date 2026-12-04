// Package sse реалізує однонапрямлену трансляцію телеметрії сервера
// через Server-Sent Events.
package sse

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"runtime"
	"time"
)

// Metrics — знімок стану процесу, що надсилається клієнту щосекунди.
type Metrics struct {
	Time       string  `json:"time"`
	Goroutines int     `json:"goroutines"`
	AllocKB    uint64  `json:"alloc_kb"`
	AllocMB    float64 `json:"alloc_mb"`
	SysKB      uint64  `json:"sys_kb"`
	NumGC      uint32  `json:"num_gc"`
}

// Collect зчитує поточні метрики середовища виконання Go.
func Collect() Metrics {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return Metrics{
		Time:       time.Now().Format(time.RFC3339),
		Goroutines: runtime.NumGoroutine(),
		AllocKB:    m.Alloc / 1024,
		AllocMB:    float64(m.Alloc*100/(1024*1024)) / 100,
		SysKB:      m.Sys / 1024,
		NumGC:      m.NumGC,
	}
}

// MetricsStream повертає обробник GET /api/v1/metrics/stream.
// interval — період між подіями (у задачі — 1 секунда).
func MetricsStream(interval time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
			return
		}

		h := w.Header()
		h.Set("Content-Type", "text/event-stream")
		h.Set("Cache-Control", "no-cache")
		h.Set("Connection", "keep-alive")
		h.Set("X-Accel-Buffering", "no") // вимикає буферизацію у nginx-проксі
		w.WriteHeader(http.StatusOK)

		log.Printf("[SSE] Нове підключення клієнта телеметрії: %s", r.RemoteAddr)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		// Перша подія — одразу, щоб клієнт не чекав цілий інтервал.
		if err := writeEvent(w, flusher, Collect()); err != nil {
			log.Printf("[SSE] Помилка запису клієнту %s: %v", r.RemoteAddr, err)
			return
		}

		for {
			select {
			case <-r.Context().Done():
				log.Printf("[SSE] Клієнт %s розірвав з'єднання. Очищення ресурсів виконано.", r.RemoteAddr)
				return
			case <-ticker.C:
				if err := writeEvent(w, flusher, Collect()); err != nil {
					log.Printf("[SSE] Помилка запису клієнту %s: %v", r.RemoteAddr, err)
					return
				}
			}
		}
	}
}

func writeEvent(w http.ResponseWriter, f http.Flusher, m Metrics) error {
	payload, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
		return err
	}
	f.Flush()
	return nil
}
