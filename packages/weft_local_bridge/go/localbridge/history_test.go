package localbridge

import (
	"context"
	"testing"

	"github.com/rs/zerolog"

	"maunium.net/go/mautrix/id"

	"github.com/rigelpesit/sennit/packages/weft_local_bridge/go/localmatrix"
)

func TestHistory(t *testing.T) {
	ctx := context.Background()
	h, err := openHistory(ctx, t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	defer h.db.Close()

	var forwarded int
	sink := h.wrap(func(*localmatrix.Event) { forwarded++ })
	room := id.RoomID("!a:local")
	msg := func(eventID id.EventID, sender id.UserID, ts int64) {
		sink(&localmatrix.Event{Kind: "timeline", RoomID: room, EventID: eventID, Sender: sender,
			Type: "m.room.message", Content: []byte(`{"msgtype":"m.text","body":"hi"}`), Timestamp: ts})
	}
	msg("$1", "@anna:local", 100)
	msg("$2", LocalUser, 200)
	msg("$3", "@anna:local", 300)
	sink(&localmatrix.Event{Kind: "typing", RoomID: room})
	if forwarded != 4 {
		t.Fatalf("every event goes on to the sink, got %d", forwarded)
	}

	events, err := h.events(ctx, room, 0, 2)
	if err != nil || len(events) != 2 || events[0].EventID != "$3" || events[1].EventID != "$2" || !events[1].IsOwn {
		t.Fatalf("newest first, own flagged: %+v, %v", events, err)
	}
	older, _ := h.events(ctx, room, events[1].Timestamp, 10)
	if len(older) != 1 || older[0].EventID != "$1" {
		t.Fatalf("paging back: %+v", older)
	}
	if last, _ := h.lastMessage(ctx, room); last == nil || last.EventID != "$3" {
		t.Fatalf("last message: %+v", last)
	}
	if n, _ := h.unread(ctx, room); n != 2 {
		t.Fatalf("own messages are not unread: %d", n)
	}
	if err = h.markRead(ctx, room); err != nil {
		t.Fatal(err)
	}
	if n, _ := h.unread(ctx, room); n != 0 {
		t.Fatalf("read: %d", n)
	}
	msg("$4", "@anna:local", 400)
	if n, _ := h.unread(ctx, room); n != 1 {
		t.Fatalf("new message after read: %d", n)
	}
}
