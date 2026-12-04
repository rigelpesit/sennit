package localbridge

import (
	"context"
	"database/sql"
	"encoding/json/jsontext"
	"errors"
	"path/filepath"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/rigelpesit/sennit/packages/weft_local_bridge/go/localmatrix"
)

// history keeps every timeline event the bridge emits, so an app can show a
// chat's messages after a restart. localmatrix holds rooms in memory only, and
// the bridge's own database stores message ids, not content.
//
// It is a database of its own (history.db), not tables in bridge.db: the sink
// runs inside the bridge's own transactions, and bridge.db has one connection.
type history struct {
	db  *dbutil.Database
	log zerolog.Logger
}

const historySchema = `
CREATE TABLE IF NOT EXISTS event (
	room_id  TEXT    NOT NULL,
	event_id TEXT    PRIMARY KEY,
	sender   TEXT    NOT NULL,
	type     TEXT    NOT NULL,
	content  TEXT    NOT NULL,
	ts       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS event_room_ts ON event (room_id, ts);
CREATE TABLE IF NOT EXISTS read_marker (
	room_id TEXT    PRIMARY KEY,
	ts      INTEGER NOT NULL
);
`

func openHistory(ctx context.Context, dataDir string, log zerolog.Logger) (*history, error) {
	db, err := dbutil.NewFromConfig("weft_local_bridge_history", dbutil.Config{PoolConfig: dbutil.PoolConfig{
		Type:         "sqlite3-fk-wal",
		URI:          "file:" + filepath.Join(dataDir, "history.db") + "?_txlock=immediate",
		MaxOpenConns: 1,
		MaxIdleConns: 1,
	}}, dbutil.ZeroLogger(log.With().Str("db_section", "history").Logger()))
	if err != nil {
		return nil, err
	}
	if _, err = db.Exec(ctx, historySchema); err != nil {
		db.Close()
		return nil, err
	}
	return &history{db: db, log: log}, nil
}

// wrap stores timeline events on their way to sink.
func (h *history) wrap(sink localmatrix.Sink) localmatrix.Sink {
	return func(e *localmatrix.Event) {
		if e.Kind == "timeline" && e.RoomID != "" && e.EventID != "" {
			_, err := h.db.Exec(context.Background(),
				`INSERT OR REPLACE INTO event (room_id, event_id, sender, type, content, ts) VALUES (?, ?, ?, ?, ?, ?)`,
				e.RoomID, e.EventID, e.Sender, e.Type, string(e.Content), e.Timestamp)
			if err != nil {
				h.log.Err(err).Str("event_id", string(e.EventID)).Msg("Failed to store event")
			}
		}
		if sink != nil {
			sink(e)
		}
	}
}

// StoredEvent is one timeline event as list_messages returns it.
type StoredEvent struct {
	EventID    id.EventID     `json:"event_id"`
	RoomID     id.RoomID      `json:"room_id"`
	Sender     id.UserID      `json:"sender"`
	SenderName string         `json:"sender_name,omitempty"`
	IsOwn      bool           `json:"is_own"`
	Type       string         `json:"type"`
	Content    jsontext.Value `json:"content"`
	Timestamp  int64          `json:"ts"`
}

// events returns up to limit events of roomID older than before (all when 0),
// newest first.
func (h *history) events(ctx context.Context, roomID id.RoomID, before int64, limit int) ([]StoredEvent, error) {
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	if before <= 0 {
		before = 1<<63 - 1
	}
	rows, err := h.db.Query(ctx,
		`SELECT event_id, sender, type, content, ts FROM event WHERE room_id = ? AND ts < ? ORDER BY ts DESC, rowid DESC LIMIT ?`,
		roomID, before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []StoredEvent{}
	for rows.Next() {
		var e StoredEvent
		var content string
		if err = rows.Scan(&e.EventID, &e.Sender, &e.Type, &content, &e.Timestamp); err != nil {
			return nil, err
		}
		e.RoomID = roomID
		e.Content = jsontext.Value(content)
		e.IsOwn = e.Sender == LocalUser
		out = append(out, e)
	}
	return out, rows.Err()
}

// lastMessage is roomID's newest m.room.message, or nil.
func (h *history) lastMessage(ctx context.Context, roomID id.RoomID) (*StoredEvent, error) {
	var e StoredEvent
	var content string
	err := h.db.QueryRow(ctx,
		`SELECT event_id, sender, type, content, ts FROM event WHERE room_id = ? AND type = ? ORDER BY ts DESC, rowid DESC LIMIT 1`,
		roomID, event.EventMessage.Type).Scan(&e.EventID, &e.Sender, &e.Type, &content, &e.Timestamp)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	e.RoomID = roomID
	e.Content = jsontext.Value(content)
	e.IsOwn = e.Sender == LocalUser
	return &e, nil
}

// unread counts others' messages in roomID newer than its read marker.
func (h *history) unread(ctx context.Context, roomID id.RoomID) (int, error) {
	var n int
	err := h.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM event WHERE room_id = ? AND type = ? AND sender != ?
		 AND ts > COALESCE((SELECT ts FROM read_marker WHERE room_id = ?), 0)`,
		roomID, event.EventMessage.Type, LocalUser, roomID).Scan(&n)
	return n, err
}

// markRead moves roomID's read marker to its newest event.
func (h *history) markRead(ctx context.Context, roomID id.RoomID) error {
	_, err := h.db.Exec(ctx,
		`INSERT INTO read_marker (room_id, ts) VALUES (?, (SELECT COALESCE(MAX(ts), 0) FROM event WHERE room_id = ?))
		 ON CONFLICT (room_id) DO UPDATE SET ts = MAX(read_marker.ts, excluded.ts)`,
		roomID, roomID)
	return err
}
