package oddsockets

// BUG-2026-1208-0060 (Go): after the connection drops the client notices,
// reconnects with ONE live socket, its subscriptions come back, and a manual
// Disconnect stays down. Runs against a real service when OS_KEY and MANAGER
// (the manager URL) are set; skipped otherwise.

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

func waitFor(done func() bool, within time.Duration) bool {
	end := time.Now().Add(within)
	for !done() && time.Now().Before(end) {
		time.Sleep(100 * time.Millisecond)
	}
	return done()
}

func TestReconnectAfterDrop(t *testing.T) {
	key, manager := os.Getenv("OS_KEY"), os.Getenv("MANAGER")
	if key == "" || manager == "" {
		t.Skip("set OS_KEY and MANAGER")
	}
	run := fmt.Sprintf("%x", time.Now().UnixNano())
	ch := "os-qa-regression-go-drop-" + run
	mk := func(id string) *Client {
		c, err := NewClient(&Config{APIKey: key, UserID: id, ManagerURL: manager})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		return c
	}
	a, b := mk("ga"+run), mk("gb"+run)
	defer b.Disconnect()

	got := make(chan *Message, 16)
	if err := a.Channel(ch).Subscribe(context.Background(), got, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Channel(ch).Subscribe(context.Background(), make(chan *Message, 16), nil); err != nil {
		t.Fatal(err)
	}

	// A silent drop is caught by the read deadline: the window comes from the
	// worker's own ping settings (pingInterval + pingTimeout).
	t.Logf("RESULT read window from the worker: %v", a.socket.readWindow)
	if a.socket.readWindow <= 0 {
		t.Fatalf("no read window set from the Engine.IO OPEN frame")
	}

	// Cut A's TCP connection under it (no WebSocket close, no Socket.IO goodbye).
	old := a.socket
	_ = old.conn.UnderlyingConn().Close()
	time.Sleep(time.Second)
	back := waitFor(func() bool { return a.IsConnected() && a.socket != old }, 30*time.Second)
	t.Logf("RESULT drop: back=%v state=%v oldSocketConnected=%v", back, a.GetConnectionState(), old.isConnected())
	if !back {
		t.Fatalf("client did not reconnect after the drop (state %v)", a.GetConnectionState())
	}
	if old.isConnected() {
		t.Fatalf("old socket still marked connected")
	}

	for len(got) > 0 {
		<-got
	}
	if _, err := b.Channel(ch).Publish(context.Background(), map[string]string{"after": "drop"}, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	t.Logf("RESULT copies after reconnect: %d", len(got))
	if len(got) != 1 {
		t.Fatalf("want 1 copy after the reconnect, got %d", len(got))
	}

	// A manual disconnect stays down.
	if err := a.Disconnect(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(8 * time.Second)
	t.Logf("RESULT manual: state=%v socketNil=%v", a.GetConnectionState(), a.socket == nil)
	if a.GetConnectionState() != Disconnected || a.socket != nil {
		t.Fatalf("manual disconnect did not stay down: state %v", a.GetConnectionState())
	}
}
