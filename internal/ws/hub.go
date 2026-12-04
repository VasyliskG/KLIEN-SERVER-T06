// Package ws реалізує повнодуплексний WebSocket-сервер на базі патерну Hub
// з підтримкою тематичних кімнат та Heartbeat Ping/Pong.
package ws

import (
	"encoding/json"
	"log"
)

// Hub — центральний диспетчер. Усі зміни стану (мапи клієнтів) відбуваються
// лише в горутині Run(), тому м'ютекси не потрібні.
type Hub struct {
	// Усі зареєстровані клієнти.
	clients map[*Client]bool
	// Індекс клієнтів за кімнатами — розсилка йде лише по потрібній кімнаті,
	// без перебору всіх підключень.
	rooms map[string]map[*Client]bool

	broadcast  chan Message
	register   chan *Client
	unregister chan *Client
}

// NewHub створює Hub з ініціалізованими каналами.
func NewHub() *Hub {
	return &Hub{
		clients:    make(map[*Client]bool),
		rooms:      make(map[string]map[*Client]bool),
		broadcast:  make(chan Message, 64),
		register:   make(chan *Client),
		unregister: make(chan *Client),
	}
}

// Run — нескінченний цикл диспетчера. Запускається в окремій горутині.
func (h *Hub) Run() {
	log.Println("[СЕРВЕР] Диспетчер WebSocket Hub успішно запущено")
	for {
		select {
		case c := <-h.register:
			h.clients[c] = true
			if h.rooms[c.room] == nil {
				h.rooms[c.room] = make(map[*Client]bool)
			}
			h.rooms[c.room][c] = true
			log.Printf("[WS] Новий клієнт підключився до кімнати [%s]: %s", c.room, c.addr)

		case c := <-h.unregister:
			if h.clients[c] {
				h.remove(c)
				log.Printf("[WS] Клієнт %s покинув кімнату [%s]", c.addr, c.room)
			}

		case msg := <-h.broadcast:
			h.deliver(msg)
		}
	}
}

// deliver розсилає повідомлення лише клієнтам кімнати відправника.
func (h *Hub) deliver(msg Message) {
	payload, err := json.Marshal(msg)
	if err != nil {
		log.Printf("[HUB] Помилка серіалізації: %v", err)
		return
	}
	log.Printf("[HUB BROADCAST] [Кімната: %s] Отримано повідомлення від %s: %q", msg.Room, msg.Sender, msg.Text)

	delivered := 0
	for c := range h.rooms[msg.Room] {
		select {
		case c.send <- payload:
			delivered++
		default:
			// Буфер клієнта переповнений — клієнт не встигає читати.
			// Відключаємо його, щоб не блокувати весь Hub.
			log.Printf("[HUB] Клієнт %s не встигає читати — відключено", c.addr)
			h.remove(c)
		}
	}
	log.Printf("[HUB BROADCAST] Сповіщено клієнтів у кімнаті [%s]: %d", msg.Room, delivered)
}

// remove видаляє клієнта з усіх мап і закриває його канал send,
// що сигналізує writePump про завершення роботи.
func (h *Hub) remove(c *Client) {
	delete(h.clients, c)
	if room := h.rooms[c.room]; room != nil {
		delete(room, c)
		if len(room) == 0 {
			delete(h.rooms, c.room)
		}
	}
	close(c.send)
}
