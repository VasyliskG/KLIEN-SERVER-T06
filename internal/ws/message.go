package ws

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"
)

// Message — повідомлення, що циркулює через Hub.
// Містить цільову кімнату та відправника, тож Hub знає, кому його ретранслювати.
type Message struct {
	Room   string `json:"room"`
	Sender string `json:"sender"`
	Text   string `json:"text"`
	Time   string `json:"time"`
}

// incoming — необов'язковий JSON-формат вхідного повідомлення від клієнта.
type incoming struct {
	Text string `json:"text"`
}

// newMessage будує Message з сирого фрейму клієнта.
// Приймається як звичайний текст (wscat), так і JSON виду {"text":"..."} (вебклієнт).
func newMessage(c *Client, raw []byte) (Message, bool) {
	text := string(bytes.TrimSpace(raw))
	if strings.HasPrefix(text, "{") {
		var in incoming
		if err := json.Unmarshal(raw, &in); err == nil {
			text = strings.TrimSpace(in.Text)
		}
	}
	if text == "" {
		return Message{}, false
	}
	return Message{
		Room:   c.room,
		Sender: c.name,
		Text:   text,
		Time:   time.Now().Format(time.RFC3339),
	}, true
}
