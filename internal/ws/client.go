package ws

import (
	"log"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	// Час на запис одного фрейму в сокет.
	writeWait = 10 * time.Second
	// Максимальний розмір вхідного повідомлення (захист від зловживань).
	maxMessageSize = 4096
	// Місткість персонального буфера відправки.
	sendBufferSize = 256
)

// Heartbeat — параметри контролю життєздатності з'єднання.
type Heartbeat struct {
	// Як часто сервер надсилає Ping (за завданням — 30–50 с).
	PingPeriod time.Duration
	// Скільки сервер чекає на будь-які дані (у т.ч. Pong) до розриву.
	// Має бути більшим за PingPeriod.
	PongWait time.Duration
}

// DefaultHeartbeat: Ping кожні 45 с, дедлайн 50 с.
func DefaultHeartbeat() Heartbeat {
	return NewHeartbeat(45 * time.Second)
}

// NewHeartbeat будує конфіг з періоду Ping; дедлайн = PingPeriod * 10/9.
func NewHeartbeat(ping time.Duration) Heartbeat {
	return Heartbeat{PingPeriod: ping, PongWait: ping * 10 / 9}
}

// Client — посередник між одним WebSocket-з'єднанням і Hub.
type Client struct {
	hub  *Hub
	conn *websocket.Conn
	send chan []byte

	room string
	name string
	addr string
	hb   Heartbeat

	// Час надсилання останнього Ping (UnixNano) — для логування RTT.
	lastPing atomic.Int64
}

// readPump вичитує повідомлення з сокета та передає їх у Hub.
// Працює в горутині обробника; єдиний читач з'єднання.
func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	c.conn.SetReadLimit(maxMessageSize)
	_ = c.conn.SetReadDeadline(time.Now().Add(c.hb.PongWait))
	c.conn.SetPongHandler(func(string) error {
		if sent := c.lastPing.Load(); sent != 0 {
			rtt := time.Since(time.Unix(0, sent)).Round(time.Microsecond)
			log.Printf("[HEARTBEAT] Ping надіслано клієнту %s -> Pong отримано успішно (RTT %s)", c.addr, rtt)
		}
		// Клієнт живий — продовжуємо дедлайн.
		return c.conn.SetReadDeadline(time.Now().Add(c.hb.PongWait))
	})

	for {
		_, raw, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure, websocket.CloseNoStatusReceived) {
				log.Printf("[WS] Розрив з'єднання з %s: %v", c.addr, err)
			}
			return
		}
		// Будь-яке повідомлення теж доводить, що клієнт живий.
		_ = c.conn.SetReadDeadline(time.Now().Add(c.hb.PongWait))

		if msg, ok := newMessage(c, raw); ok {
			c.hub.broadcast <- msg
		}
	}
}

// writePump — єдиний записувач у з'єднання: повідомлення з c.send та Ping-фрейми.
// Завдяки цьому *websocket.Conn ніколи не пишеться з двох горутин одночасно.
func (c *Client) writePump() {
	ticker := time.NewTicker(c.hb.PingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				// Hub закрив канал — клієнта видалено.
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, message); err != nil {
				return
			}

		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			c.lastPing.Store(time.Now().UnixNano())
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				log.Printf("[HEARTBEAT] Не вдалося надіслати Ping клієнту %s: %v", c.addr, err)
				return
			}
		}
	}
}
