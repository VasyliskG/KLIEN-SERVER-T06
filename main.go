// Real-Time Operations Gateway: SSE-телеметрія + WebSocket Hub з кімнатами.
package main

import (
	"context"
	"embed"
	"errors"
	"flag"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"realtime-gateway/internal/sse"
	"realtime-gateway/internal/ws"
)

//go:embed web
var webFS embed.FS

func main() {
	addr := flag.String("addr", ":8080", "адреса HTTP-слухача")
	ping := flag.Duration("ping", 45*time.Second, "період Ping-фреймів WebSocket (30–50 с)")
	flag.Parse()

	log.SetFlags(log.Ltime)
	log.Println("=== Сервіс реального часу (SSE & WebSockets Gateway) ===")

	hub := ws.NewHub()
	go hub.Run()

	static, err := fs.Sub(webFS, "web")
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle("GET /api/v1/metrics/stream", sse.MetricsStream(time.Second))
	mux.Handle("GET /api/v1/ws", ws.ServeWS(hub, ws.NewHeartbeat(*ping)))
	mux.Handle("GET /", http.FileServer(http.FS(static)))

	// Контекст, що скасовується на Ctrl+C / SIGTERM. Він стає базовим для
	// всіх запитів, тож SSE-обробники коректно завершуються при зупинці.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}

	go func() {
		log.Printf("[СЕРВЕР] HTTP-слухач відкрито на порту %s", *addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[СЕРВЕР] Помилка: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("[СЕРВЕР] Отримано сигнал зупинки, завершення роботи...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("[СЕРВЕР] Shutdown: %v", err)
	}
	log.Println("[СЕРВЕР] Зупинено")
}
