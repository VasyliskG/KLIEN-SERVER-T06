package ws

import (
	"log"
	"net/http"
	"strings"

	"github.com/gorilla/websocket"
)

// DefaultRoom — кімната, якщо параметр ?room= не задано.
const DefaultRoom = "general"

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true // Дозволяє підключення з будь-яких джерел (навчальний проєкт)
	},
}

// ServeWS повертає обробник GET /api/v1/ws?room=<кімната>&name=<ім'я>.
func ServeWS(hub *Hub, hb Heartbeat) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("[WS] Upgrade failed: %v", err)
			return
		}

		q := r.URL.Query()
		name := sanitize(q.Get("name"), 32)
		if name == "" {
			name = r.RemoteAddr
		}
		room := strings.ToLower(sanitize(q.Get("room"), 32))
		if room == "" {
			room = DefaultRoom
		}

		c := &Client{
			hub:  hub,
			conn: conn,
			send: make(chan []byte, sendBufferSize),
			room: room,
			name: name,
			addr: r.RemoteAddr,
			hb:   hb,
		}
		hub.register <- c

		go c.writePump()
		c.readPump() // блокує до розриву з'єднання
	}
}

// sanitize обрізає пробіли, керівні символи та довжину рядка.
func sanitize(s string, max int) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, strings.TrimSpace(s))
	if r := []rune(s); len(r) > max {
		s = string(r[:max])
	}
	return s
}
