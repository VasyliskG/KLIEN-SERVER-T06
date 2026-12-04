package ws

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func dial(t *testing.T, srvURL, query string) *websocket.Conn {
	t.Helper()
	u := "ws" + strings.TrimPrefix(srvURL, "http") + "/ws?" + query
	c, _, err := websocket.DefaultDialer.Dial(u, nil)
	if err != nil {
		t.Fatalf("dial %s: %v", u, err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func readMsg(t *testing.T, c *websocket.Conn, wait time.Duration) (Message, error) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(wait))
	_, raw, err := c.ReadMessage()
	if err != nil {
		return Message{}, err
	}
	var m Message
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("bad json %q: %v", raw, err)
	}
	return m, nil
}

func TestRoomIsolation(t *testing.T) {
	hub := NewHub()
	go hub.Run()
	srv := httptest.NewServer(ServeWS(hub, DefaultHeartbeat()))
	defer srv.Close()

	a1 := dial(t, srv.URL, "room=alerts&name=a1")
	a2 := dial(t, srv.URL, "room=alerts&name=a2")
	g := dial(t, srv.URL, "")          // кімната за замовчуванням
	time.Sleep(100 * time.Millisecond) // дати Hub зареєструвати клієнтів

	if err := a1.WriteMessage(websocket.TextMessage, []byte("Перегрів node-03")); err != nil {
		t.Fatal(err)
	}

	for _, c := range []*websocket.Conn{a1, a2} {
		m, err := readMsg(t, c, time.Second)
		if err != nil {
			t.Fatalf("alerts client did not receive: %v", err)
		}
		if m.Room != "alerts" || m.Sender != "a1" || m.Text != "Перегрів node-03" {
			t.Fatalf("unexpected message: %+v", m)
		}
	}

	if m, err := readMsg(t, g, 300*time.Millisecond); err == nil {
		t.Fatalf("general client must not receive alerts message, got %+v", m)
	}

	// JSON-формат вхідного повідомлення та кімната general.
	g2 := dial(t, srv.URL, "room=general&name=g2")
	time.Sleep(50 * time.Millisecond)
	_ = g2.WriteJSON(map[string]string{"text": "hello"})
	m, err := readMsg(t, g2, time.Second)
	if err != nil || m.Room != DefaultRoom || m.Text != "hello" {
		t.Fatalf("general json message: %+v %v", m, err)
	}
}

func TestPingPong(t *testing.T) {
	hub := NewHub()
	go hub.Run()
	srv := httptest.NewServer(ServeWS(hub, NewHeartbeat(100*time.Millisecond)))
	defer srv.Close()

	c := dial(t, srv.URL, "room=ops")
	pings := make(chan struct{}, 10)
	c.SetPingHandler(func(data string) error {
		pings <- struct{}{}
		return c.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(time.Second))
	})
	// Ping/Pong обробляються лише під час читання.
	go func() {
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}()

	for i := 0; i < 3; i++ {
		select {
		case <-pings:
		case <-time.After(time.Second):
			t.Fatalf("ping %d not received", i+1)
		}
	}
	// Після 3 ping-циклів (довше за PongWait) з'єднання живе завдяки Pong.
}

func TestDeadClientDropped(t *testing.T) {
	hub := NewHub()
	go hub.Run()
	srv := httptest.NewServer(ServeWS(hub, NewHeartbeat(100*time.Millisecond)))
	defer srv.Close()

	c := dial(t, srv.URL, "")
	// Клієнт нічого не читає → не відповідає Pong → сервер закриває сокет
	// після PongWait. Перевіряємо: читання після паузи дає помилку закриття.
	time.Sleep(400 * time.Millisecond)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	c.SetPingHandler(func(string) error { return nil }) // не відповідаємо
	for {
		if _, _, err := c.ReadMessage(); err != nil {
			if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
				t.Fatal("server did not close unresponsive connection")
			}
			return
		}
	}
}
