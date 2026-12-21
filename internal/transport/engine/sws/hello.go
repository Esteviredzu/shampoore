package sws

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	SubprotocolTelemetry = "telemetry.v1"

	AuthTokenVersion       = "v1"
	AuthTokenWindowMinutes = 2
	authNonceBytes         = 12
	MaxAuthTokenLen        = 160

	HelloType = "hello"

	MaxHelloBytes = 1024

	HelloReadTimeout = 400 * time.Millisecond

	MaxRoomLen = 128
)

type HelloFrame struct {
	Type  string `json:"type"`
	Room  string `json:"room"`
	Token string `json:"token"`
}

func EncodeHello(room, password string, now time.Time) ([]byte, error) {
	room = strings.TrimSpace(room)
	if room == "" {
		return nil, ErrEmptyRoom
	}
	frame := HelloFrame{
		Type:  HelloType,
		Room:  room,
		Token: BuildAuthToken(room, password, now),
	}
	return json.Marshal(frame)
}

var ErrEmptyRoom = helloError("sws: room is required")

type helloError string

func (e helloError) Error() string { return string(e) }

func ParseHello(data []byte) (HelloFrame, bool) {
	if len(data) == 0 || len(data) > MaxHelloBytes {
		return HelloFrame{}, false
	}
	var frame HelloFrame
	if err := json.Unmarshal(data, &frame); err != nil {
		return HelloFrame{}, false
	}
	if !strings.EqualFold(strings.TrimSpace(frame.Type), HelloType) {
		return HelloFrame{}, false
	}
	room := strings.TrimSpace(frame.Room)
	if room == "" || len(room) > MaxRoomLen || strings.Contains(room, "/") {
		return HelloFrame{}, false
	}
	frame.Room = room
	frame.Token = strings.TrimSpace(frame.Token)
	return frame, true
}

func BuildAuthToken(room, password string, now time.Time) string {
	minute := now.UTC().Unix() / 60
	nonce := make([]byte, authNonceBytes)
	if _, err := rand.Read(nonce); err != nil {
		var fallback [8]byte
		binary.BigEndian.PutUint64(fallback[:], uint64(now.UTC().UnixNano()))
		copy(nonce, fallback[:])
	}
	nonceHex := hex.EncodeToString(nonce)
	minuteStr := strconv.FormatInt(minute, 10)
	return AuthTokenVersion + "." + minuteStr + "." + nonceHex + "." +
		signAuthToken(room, minuteStr, nonceHex, password)
}

func AuthProtocols(room, password string, now time.Time) []string {
	return []string{SubprotocolTelemetry}
}

func LegacyAuthProtocols(room, password string, now time.Time) []string {
	if strings.TrimSpace(password) == "" {
		return []string{SubprotocolTelemetry}
	}
	return []string{SubprotocolTelemetry, BuildAuthToken(room, password, now)}
}

func VerifyAuthToken(room, password, token string, now time.Time) bool {
	if room == "" || password == "" {
		return false
	}
	token = strings.TrimSpace(token)
	if token == "" || len(token) > MaxAuthTokenLen {
		return false
	}
	parts := strings.Split(token, ".")
	if len(parts) != 4 || parts[0] != AuthTokenVersion {
		return false
	}
	minuteStr := parts[1]
	minute, err := strconv.ParseInt(minuteStr, 10, 64)
	if err != nil {
		return false
	}
	nonceHex := parts[2]
	if len(nonceHex) < 2 || len(nonceHex) > 64 {
		return false
	}
	if _, err := hex.DecodeString(nonceHex); err != nil {
		return false
	}
	current := now.UTC().Unix() / 60
	diff := current - minute
	if diff > AuthTokenWindowMinutes || diff < -AuthTokenWindowMinutes {
		return false
	}
	want := signAuthToken(room, minuteStr, nonceHex, password)
	return hmac.Equal([]byte(want), []byte(strings.ToLower(parts[3])))
}

func signAuthToken(room, minuteStr, nonceHex, password string) string {
	mac := hmac.New(sha256.New, []byte(password))
	_, _ = mac.Write([]byte(room + ":" + minuteStr + ":" + nonceHex))
	return hex.EncodeToString(mac.Sum(nil))
}

func WSProtocols(r *http.Request) []string {
	var out []string
	for _, value := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, part := range strings.Split(value, ",") {
			if part = strings.TrimSpace(part); part != "" {
				out = append(out, part)
			}
		}
	}
	return out
}

func AuthTokenFromProtocols(protocols []string) string {
	for _, p := range protocols {
		if strings.HasPrefix(p, AuthTokenVersion+".") {
			return p
		}
	}
	return ""
}

func AuthTokenFromRequest(r *http.Request) string {
	return AuthTokenFromProtocols(WSProtocols(r))
}

func EncodeHelloFrame(frame HelloFrame) ([]byte, error) {
	return json.Marshal(frame)
}
