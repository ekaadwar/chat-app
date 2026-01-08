package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	socketio "github.com/ismhdez/socket.io-golang/v4"
)

type SendMessagePayload struct {
	To   string `json:"to"`
	Text string `json:"text"`
}

type Message struct {
	ID        uint64    `json:"id"`
	From      string    `json:"from"`
	To        string    `json:"to"`
	Text      string    `json:"text"`
	CreatedAt time.Time `json:"created_at"`
}

var msgSeq uint64

func main() {
	port := env("PORT", "3000")

	io := socketio.New()

	// Optional: authorization hook (demo: allow all)
	io.OnAuthorization(func(socket *socketio.Socket, params map[string]string) (bool, string) {
		return true, ""
	})

	io.OnConnection(func(socket *socketio.Socket) {
		// Ambil userId dari query: ws://host/socket.io/?userId=2
		userID := socket.Conn.Query("userId")
		if userID == "" {
			_ = socket.Emit("error", map[string]any{"message": "missing userId"})
			_ = socket.Disconnect()
			return
		}

		// Room per user -> gampang untuk push “ke user tertentu”
		room := "user:" + userID
		socket.Join(room)

		log.Printf("connected sid=%s user=%s rooms=%v", socket.Id, userID, socket.Rooms())
		_ = socket.Emit("connected", map[string]any{"userId": userID, "sid": socket.Id})

		// Event: kirim pesan
		socket.On("send_message", func(event *socketio.EventPayload) {
			payload, err := parseSendMessage(event)
			if err != nil {
				if event.Ack != nil {
					event.Ack(map[string]any{"ok": false, "error": err.Error()})
				}
				return
			}

			msgSeq++
			msg := Message{
				ID:        msgSeq,
				From:      userID,
				To:        payload.To,
				Text:      payload.Text,
				CreatedAt: time.Now().UTC(),
			}

			// Push ke penerima (client 2)
			_ = io.To("user:" + payload.To).Emit("new_message", msg)

			// Echo ke pengirim (biar kalau user1 login di 2 device tetap sinkron)
			_ = io.To("user:" + userID).Emit("message_sent", msg)

			// Ack (opsional)
			if event.Ack != nil {
				event.Ack(map[string]any{"ok": true, "message": msg})
			}
		})

		socket.On("disconnect", func(event *socketio.EventPayload) {
			log.Printf("disconnected sid=%s user=%s err=%v", socket.Id, userID, event.Error)
		})
	})

	mux := http.NewServeMux()
	// Endpoint Socket.IO
	mux.Handle("/socket.io/", io.HttpHandler())

	// Health check
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":   true,
			"time": time.Now().UTC().Format(time.RFC3339),
		})
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           withCORS(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("socket.io server listening on :%s", port)
		log.Printf("path: /socket.io/ (websocket transport only)")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	// graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Println("shutting down...")
	_ = srv.Close()
	io.Close()
}

func parseSendMessage(event *socketio.EventPayload) (SendMessagePayload, error) {
	var out SendMessagePayload
	if len(event.Data) == 0 || event.Data[0] == nil {
		return out, simpleErr("payload missing")
	}

	// Biasanya object JS masuk sebagai map[string]any
	m, ok := event.Data[0].(map[string]any)
	if !ok {
		// fallback: kalau dikirim sebagai string JSON
		if s, ok := event.Data[0].(string); ok {
			if err := json.Unmarshal([]byte(s), &out); err == nil {
				return out, nil
			}
		}
		return out, simpleErr("payload must be object {to,text}")
	}

	to, _ := m["to"].(string)
	text, _ := m["text"].(string)
	if to == "" || text == "" {
		return out, simpleErr("fields 'to' and 'text' required")
	}

	out.To = to
	out.Text = text
	return out, nil
}

type simpleErr string

func (e simpleErr) Error() string { return string(e) }

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// untuk dev; produksi sebaiknya spesifik origin
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
