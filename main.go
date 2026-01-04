package main

import (
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

type Client struct {
	conn *websocket.Conn
	room string
}

var (
	upgrader = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
	rooms = make(map[string][]*Client)
	mu    sync.Mutex
)

func main() {
	http.Handle("/", http.FileServer(http.Dir("./public")))

	http.HandleFunc("/ws", wsHandler)

	log.Println("Server running on http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	room := r.URL.Query().Get("room")
	if room == "" {
		http.Error(w, "room required", http.StatusBadRequest)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	client := &Client{conn: conn, room: room}

	mu.Lock()
	rooms[room] = append(rooms[room], client)
	mu.Unlock()

	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			removeClient(client)
			return
		}

		broadcast(room, client, msg)
	}
}

func broadcast(room string, sender *Client, msg []byte) {
	mu.Lock()
	defer mu.Unlock()

	for _, c := range rooms[room] {
		if c != sender {
			c.conn.WriteMessage(websocket.TextMessage, msg)
		}
	}
}

func removeClient(client *Client) {
	mu.Lock()
	defer mu.Unlock()

	clients := rooms[client.room]
	for i, c := range clients {
		if c == client {
			rooms[client.room] = append(clients[:i], clients[i+1:]...)
			break
		}
	}
}
