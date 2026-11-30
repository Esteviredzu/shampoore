package yandexboard

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/coder/websocket"
)

type Board struct {
	t       *testing.T
	srv     *httptest.Server
	restore func()

	mu       sync.Mutex
	clients  map[*client]struct{}
	rejected int
}

type client struct {
	conn        *websocket.Conn
	writeMu     sync.Mutex
	participant string

	mu sync.Mutex
}

func New(t *testing.T) *Board {
	t.Helper()
	b := &Board{
		t:       t,
		clients: make(map[*client]struct{}),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/guest/", func(w http.ResponseWriter, r *http.Request) {
		hash := r.URL.Query().Get("hash")
		payload := map[string]any{"u": "user-" + hash[:8], "n": "mock-guest"}
		raw, _ := json.Marshal(payload)
		token := "mock." + base64.RawURLEncoding.EncodeToString(raw) + ".sig"
		http.SetCookie(w, &http.Cookie{
			Name:  "token_" + hash,
			Value: token,
			Path:  "/",
		})
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("<html>board</html>"))
	})
	mux.HandleFunc("/api", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"result":1}`))
	})
	mux.HandleFunc("/socket.io/", b.serveWS)
	b.srv = httptest.NewServer(mux)
	t.Cleanup(b.Close)
	return b
}

func (b *Board) Close() {
	if b.restore != nil {
		b.restore()
		b.restore = nil
	}
	b.mu.Lock()
	clients := make([]*client, 0, len(b.clients))
	for c := range b.clients {
		clients = append(clients, c)
	}
	b.clients = map[*client]struct{}{}
	b.mu.Unlock()
	for _, c := range clients {
		_ = c.conn.Close(websocket.StatusNormalClosure, "closing")
	}
	b.srv.Close()
}

func (b *Board) WSURL() string {
	return "ws" + strings.TrimPrefix(b.srv.URL, "http") + "/socket.io/?EIO=4&transport=websocket"
}

func (b *Board) Install(setEndpoints func(apiOrigin, wsURL string) (restore func())) {
	if setEndpoints != nil {
		b.restore = setEndpoints(b.srv.URL, b.WSURL())
	}
	b.t.Cleanup(b.Close)
}

func (b *Board) serveWS(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	conn.SetReadLimit(-1)
	c := &client{conn: conn}
	b.mu.Lock()
	b.clients[c] = struct{}{}
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		delete(b.clients, c)
		b.mu.Unlock()
		_ = conn.Close(websocket.StatusNormalClosure, "bye")
	}()

	b.write(c, `0{"sid":"mock","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`)
	for {
		_, data, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		b.handle(c, string(data))
	}
}

func (b *Board) write(c *client, raw string) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.conn.Write(context.Background(), websocket.MessageText, []byte(raw))
}

func (b *Board) handle(c *client, raw string) {
	switch {
	case raw == "2":
		b.write(c, "3")
		return
	case raw == "40":
		b.write(c, `40{"sid":"mock"}`)
		return
	}
	pkt, err := parsePacket(raw)
	if err != nil || pkt.SocketType != socketEvent {
		return
	}
	arr, _ := pkt.Payload.([]any)
	if len(arr) < 2 {
		return
	}
	event, _ := arr[0].(string)
	data, _ := arr[1].(map[string]any)
	switch event {
	case "im":
		b.write(c, `42["subscribed"]`)
		b.write(c, "430[]")
		return
	case "dashboard":
	default:
		return
	}
	action, _ := data["action"].(string)
	if participant, _ := data["participant"].(string); participant != "" {
		c.mu.Lock()
		c.participant = participant
		c.mu.Unlock()
	}
	switch action {
	case "subscribe-slide-dashboard":
		b.write(c, ackPacket(pkt.PacketID, []any{map[string]any{"result": 1, "objects": []any{}}}))
	case "get-client-participant_numbers":
		b.write(c, ackPacket(pkt.PacketID, []any{map[string]any{"result": 1}}))
	case "create-objects", "update-objects":

		b.reject()
		b.write(c, ackPacket(pkt.PacketID, []any{map[string]any{"result": false}}))
	case "modify-objects":
		if !b.validObjects(data) {
			b.reject()
			b.write(c, ackPacket(pkt.PacketID, []any{map[string]any{"result": false}}))
			return
		}
		b.write(c, ackPacket(pkt.PacketID, []any{map[string]any{"result": true}}))
		b.broadcastObjects(c, action, data)
	case "drop-objects":
		if !b.validObjects(data) {
			b.reject()
			return
		}
		b.broadcastObjects(c, action, data)
	}
}

var boardAttributes = map[string]struct{}{
	"id":          {},
	"parent":      {},
	"type":        {},
	"value":       {},
	"style":       {},
	"vertex":      {},
	"path":        {},
	"stroke":      {},
	"strokeWidth": {},
	"index":       {},
	"base_width":  {},
	"base_height": {},
	"creatorHash": {},
}

func (b *Board) RejectedObjects() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rejected
}

func (b *Board) reject() {
	b.mu.Lock()
	b.rejected++
	b.mu.Unlock()
}

func (b *Board) validObjects(data map[string]any) bool {
	payload, _ := data["data"].(map[string]any)
	if payload == nil {
		return true
	}
	objects, ok := payload["objects"].([]any)
	if !ok {
		return true
	}
	for _, obj := range objects {
		if !validBoardObject(obj) {
			return false
		}
	}
	return true
}

var (
	boardObjectKeys = map[string]struct{}{
		"_attributes_": {}, "mxGeometry": {}, "Object": {}, "hash": {},
	}
	geometryAttributeKeys = map[string]struct{}{
		"x": {}, "y": {}, "width": {}, "height": {}, "as": {},
	}
	objectAttributeKeys = map[string]struct{}{
		"x": {}, "y": {}, "as": {},
	}
	boardConstants = map[string]string{
		"vertex":      "1",
		"type":        "dragline",
		"path":        "m 0 0 l 1 1",
		"stroke":      "rgba(17,17,17)",
		"strokeWidth": "1",
		"base_width":  "1",
		"base_height": "1",
		"index":       "1",
	}
	boardStyle = "html=1;aspect=fixed;fillColor=#00000000;" +
		"strokeColor=#00000000;connectable=0;rotatable=0;" +
		"allowArrows=0;editable=0"
)

func validBoardObject(obj any) bool {
	m, ok := obj.(map[string]any)
	if !ok || !exactKeys(m, boardObjectKeys) {
		return false
	}
	attrs, ok := m["_attributes_"].(map[string]any)
	if !ok || !exactKeys(attrs, boardAttributes) {
		return false
	}
	id, _ := attrs["id"].(string)
	if id == "" {
		return false
	}
	if hash, _ := m["hash"].(string); hash != id {
		return false
	}
	if creator, _ := attrs["creatorHash"].(string); creator == "" {
		return false
	}
	if parent, _ := attrs["parent"].(string); parent == "" {
		return false
	}
	if _, ok := attrs["value"].(string); !ok {
		return false
	}
	if style, _ := attrs["style"].(string); style != boardStyle {
		return false
	}
	for key, want := range boardConstants {
		if got, _ := attrs[key].(string); got != want {
			return false
		}
	}
	return validWrapper(m["mxGeometry"], geometryAttributeKeys, map[string]string{
		"x": "0", "y": "0", "width": "1", "height": "1", "as": "geometry",
	}) && validWrapper(m["Object"], objectAttributeKeys, map[string]string{
		"x": "-25", "y": "-25", "as": "offset",
	})
}

func validWrapper(raw any, allowed map[string]struct{}, want map[string]string) bool {
	arr, ok := raw.([]any)
	if !ok || len(arr) != 1 {
		return false
	}
	item, ok := arr[0].(map[string]any)
	if !ok || !exactKeys(item, map[string]struct{}{"_attributes_": {}}) {
		return false
	}
	attrs, ok := item["_attributes_"].(map[string]any)
	if !ok || !exactKeys(attrs, allowed) || len(attrs) != len(want) {
		return false
	}
	for key, value := range want {
		if got, _ := attrs[key].(string); got != value {
			return false
		}
	}
	return true
}

func exactKeys(obj map[string]any, allowed map[string]struct{}) bool {
	if len(obj) != len(allowed) {
		return false
	}
	for key := range obj {
		if _, ok := allowed[key]; !ok {
			return false
		}
	}
	return true
}

func ackPacket(id int, payload any) string {
	raw, _ := json.Marshal(payload)
	return "43" + itoa(id) + string(raw)
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

func (b *Board) broadcastObjects(sender *client, action string, data map[string]any) {
	payload, _ := data["data"].(map[string]any)
	if payload == nil {
		return
	}
	objects, _ := payload["objects"].([]any)
	if len(objects) == 0 {
		return
	}
	sender.mu.Lock()
	participant := sender.participant
	sender.mu.Unlock()

	b.mu.Lock()
	clients := make([]*client, 0, len(b.clients))
	for c := range b.clients {
		if c != sender {
			clients = append(clients, c)
		}
	}
	b.mu.Unlock()

	for _, obj := range objects {
		m, ok := obj.(map[string]any)
		if !ok {
			continue
		}
		event := map[string]any{
			"action": "server-" + action,
			"data":   map[string]any{"objects": []any{m}},
		}
		if participant != "" {
			event["participant"] = participant
		}
		raw, _ := json.Marshal([]any{"dashboard", event})
		for _, c := range clients {
			b.write(c, "42"+string(raw))
		}
	}
}

const socketEvent = "2"

type packet struct {
	SocketType string
	PacketID   int
	Payload    any
}

func parsePacket(raw string) (*packet, error) {
	if raw == "" || raw[0] != '4' {
		return nil, errors.New("parse: not an engine.io message")
	}
	rest := raw[1:]
	if rest == "" {
		return &packet{}, nil
	}
	p := &packet{SocketType: rest[:1]}
	rest = rest[1:]
	for len(rest) > 0 && rest[0] >= '0' && rest[0] <= '9' {
		p.PacketID = p.PacketID*10 + int(rest[0]-'0')
		rest = rest[1:]
	}
	if rest != "" {
		if err := json.Unmarshal([]byte(rest), &p.Payload); err != nil {
			p.Payload = rest
		}
	}
	return p, nil
}
