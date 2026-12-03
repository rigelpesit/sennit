// Package localmatrix is an in-process implementation of mautrix-go's
// bridgev2.MatrixConnector. Instead of talking to a homeserver, it keeps room
// state in memory and hands every Matrix-shaped event to a Sink callback.
//
// This is the seam an app (e.g. a Sennit fork, via FFI) plugs into to run
// mautrix network connectors on-device.
package localmatrix

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/random"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Event is what the connector emits. It is deliberately flat and
// JSON-serialisable so it can cross an FFI boundary unchanged.
type Event struct {
	// Kind is one of: timeline, state, room_created, room_deleted, receipt,
	// typing, tag, mute, profile, bridge_status, message_status.
	Kind      string         `json:"kind"`
	RoomID    id.RoomID      `json:"room_id,omitempty"`
	EventID   id.EventID     `json:"event_id,omitempty"`
	Sender    id.UserID      `json:"sender,omitempty"`
	Type      string         `json:"type,omitempty"`
	StateKey  *string        `json:"state_key,omitempty"`
	Content   jsontext.Value `json:"content,omitempty"`
	Timestamp int64          `json:"ts,omitempty"`
	Backfill  bool           `json:"backfill,omitempty"`
}

// Sink receives every emitted event. It must not block for long.
type Sink func(*Event)

type Room struct {
	ID          id.RoomID
	Name        string
	IsDirect    bool
	Members     map[id.UserID]*event.MemberEventContent
	PowerLevels *event.PowerLevelsEventContent
	State       map[string]*event.Event // "type\x00stateKey"
}

type Profile struct {
	Name      string
	AvatarURL id.ContentURIString
}

type Connector struct {
	Domain   string    // fake server name used in IDs, e.g. "local"
	UserID   id.UserID // the human using the app, e.g. @me:local
	MediaDir string    // where uploaded media is stored
	Sink     Sink
	Log      zerolog.Logger

	Bridge *bridgev2.Bridge
	bot    *Intent

	lock     sync.RWMutex
	rooms    map[id.RoomID]*Room
	intents  map[id.UserID]*Intent
	profiles map[id.UserID]*Profile
	events   map[id.EventID]*event.Event
}

var (
	_ bridgev2.MatrixConnector = (*Connector)(nil)
	_ bridgev2.MatrixAPI       = (*Intent)(nil)
)

func New(domain string, user id.UserID, mediaDir string, sink Sink, log zerolog.Logger) *Connector {
	c := &Connector{
		Domain:   domain,
		UserID:   user,
		MediaDir: mediaDir,
		Sink:     sink,
		Log:      log,
		rooms:    make(map[id.RoomID]*Room),
		intents:  make(map[id.UserID]*Intent),
		profiles: make(map[id.UserID]*Profile),
		events:   make(map[id.EventID]*event.Event),
	}
	c.bot = c.intentFor(id.NewUserID("bot", domain), false)
	return c
}

// ---- emitting ----

func (c *Connector) emit(e *Event) {
	if c.Sink != nil {
		c.Sink(e)
	}
}

func marshalContent(content any) jsontext.Value {
	if content == nil {
		return nil
	}
	data, err := json.Marshal(content)
	if err != nil {
		return jsontext.Value(fmt.Sprintf(`{"error":%q}`, err.Error()))
	}
	return data
}

// ---- lookups used by the app layer ----

func (c *Connector) RoomName(roomID id.RoomID) string {
	c.lock.RLock()
	defer c.lock.RUnlock()
	if r, ok := c.rooms[roomID]; ok {
		return r.Name
	}
	return ""
}

func (c *Connector) DisplayName(userID id.UserID) string {
	c.lock.RLock()
	defer c.lock.RUnlock()
	if p, ok := c.profiles[userID]; ok && p.Name != "" {
		return p.Name
	}
	return userID.String()
}

// SendText injects a message from the local user into the bridge, exactly as
// if a homeserver had delivered it over an appservice transaction.
func (c *Connector) SendText(ctx context.Context, roomID id.RoomID, text string) (id.EventID, bridgev2.EventHandlingResult) {
	evt := &event.Event{
		Sender:    c.UserID,
		Type:      event.EventMessage,
		Timestamp: time.Now().UnixMilli(),
		ID:        c.randomEventID(),
		RoomID:    roomID,
		Content: event.Content{Parsed: &event.MessageEventContent{
			MsgType: event.MsgText,
			Body:    text,
		}},
	}
	c.storeEvent(evt)
	c.emit(&Event{
		Kind: "timeline", RoomID: roomID, EventID: evt.ID, Sender: evt.Sender,
		Type: evt.Type.Type, Content: marshalContent(&evt.Content), Timestamp: evt.Timestamp,
	})
	return evt.ID, c.Bridge.QueueMatrixEvent(ctx, evt)
}

// ---- bridgev2.MatrixConnector ----

func (c *Connector) Init(br *bridgev2.Bridge)        { c.Bridge = br }
func (c *Connector) Start(ctx context.Context) error { return nil }
func (c *Connector) PreStop()                        {}
func (c *Connector) Stop()                           {}

// BotIntent is required by bridgev2.NewBridge (unexported botIntentGetter).
func (c *Connector) BotIntent() bridgev2.MatrixAPI { return c.bot }

func (c *Connector) GetCapabilities() *bridgev2.MatrixCapabilities {
	return &bridgev2.MatrixCapabilities{
		AutoJoinInvites:       true,
		BatchSending:          true,
		ArbitraryMemberChange: true,
	}
}

const ghostPrefix = "ghost_"

func (c *Connector) ParseGhostMXID(userID id.UserID) (networkid.UserID, bool) {
	localpart, server, err := userID.Parse()
	if err != nil || server != c.Domain || !strings.HasPrefix(localpart, ghostPrefix) {
		return "", false
	}
	decoded, err := id.DecodeUserLocalpart(strings.TrimPrefix(localpart, ghostPrefix))
	if err != nil {
		return "", false
	}
	return networkid.UserID(decoded), true
}

func (c *Connector) FormatGhostMXID(userID networkid.UserID) id.UserID {
	return id.NewUserID(ghostPrefix+id.EncodeUserLocalpart(string(userID)), c.Domain)
}

func (c *Connector) GhostIntent(userID networkid.UserID) bridgev2.MatrixAPI {
	return c.intentFor(c.FormatGhostMXID(userID), false)
}

// NewUserIntent gives the local user a "double puppet", so messages you send
// from other Telegram clients show up as you rather than as a ghost.
func (c *Connector) NewUserIntent(ctx context.Context, userID id.UserID, accessToken string) (bridgev2.MatrixAPI, string, error) {
	if userID != c.UserID {
		return nil, accessToken, nil
	}
	return c.intentFor(userID, true), accessToken, nil
}

func (c *Connector) SendBridgeStatus(ctx context.Context, state *status.BridgeState) error {
	c.emit(&Event{Kind: "bridge_status", Content: marshalContent(state), Timestamp: time.Now().UnixMilli()})
	return nil
}

func (c *Connector) SendMessageStatus(ctx context.Context, ms *bridgev2.MessageStatus, info *bridgev2.MessageStatusEventInfo) {
	payload := map[string]any{
		"status":       ms.Status,
		"reason":       ms.ErrorReason,
		"message":      ms.Message,
		"new_event_id": info.NewEventID,
	}
	if ms.InternalError != nil {
		payload["error"] = ms.InternalError.Error()
	}
	c.emit(&Event{
		Kind: "message_status", RoomID: info.RoomID, EventID: info.SourceEventID,
		Content: marshalContent(payload), Timestamp: time.Now().UnixMilli(),
	})
}

const directMediaPrefix = "direct_"

func (c *Connector) GenerateContentURI(ctx context.Context, mediaID networkid.MediaID) (id.ContentURIString, error) {
	return id.ContentURI{
		Homeserver: c.Domain,
		FileID:     directMediaPrefix + base64.RawURLEncoding.EncodeToString(mediaID),
	}.CUString(), nil
}

func (c *Connector) ParseContentURI(ctx context.Context, uri id.ContentURIString) (networkid.MediaID, error) {
	parsed, err := id.ParseContentURI(string(uri))
	if err != nil {
		return nil, err
	}
	if parsed.Homeserver != c.Domain || !strings.HasPrefix(parsed.FileID, directMediaPrefix) {
		return nil, fmt.Errorf("not a direct media URI: %s", uri)
	}
	return base64.RawURLEncoding.DecodeString(strings.TrimPrefix(parsed.FileID, directMediaPrefix))
}

func (c *Connector) GetPowerLevels(ctx context.Context, roomID id.RoomID) (*event.PowerLevelsEventContent, error) {
	c.lock.RLock()
	defer c.lock.RUnlock()
	if r, ok := c.rooms[roomID]; ok && r.PowerLevels != nil {
		return r.PowerLevels, nil
	}
	return &event.PowerLevelsEventContent{}, nil
}

func (c *Connector) GetMembers(ctx context.Context, roomID id.RoomID) (map[id.UserID]*event.MemberEventContent, error) {
	c.lock.RLock()
	defer c.lock.RUnlock()
	out := make(map[id.UserID]*event.MemberEventContent)
	if r, ok := c.rooms[roomID]; ok {
		for k, v := range r.Members {
			out[k] = v
		}
	}
	return out, nil
}

func (c *Connector) GetMemberInfo(ctx context.Context, roomID id.RoomID, userID id.UserID) (*event.MemberEventContent, error) {
	c.lock.RLock()
	defer c.lock.RUnlock()
	if r, ok := c.rooms[roomID]; ok {
		return r.Members[userID], nil
	}
	return nil, nil
}

func (c *Connector) BatchSend(ctx context.Context, roomID id.RoomID, req *mautrix.ReqBeeperBatchSend, extras []*bridgev2.MatrixSendExtra) (*mautrix.RespBeeperBatchSend, error) {
	resp := &mautrix.RespBeeperBatchSend{EventIDs: make([]id.EventID, len(req.Events))}
	for i, evt := range req.Events {
		if evt.ID == "" {
			evt.ID = c.randomEventID()
		}
		evt.RoomID = roomID
		c.storeEvent(evt)
		resp.EventIDs[i] = evt.ID
		c.emit(&Event{
			Kind: "timeline", RoomID: roomID, EventID: evt.ID, Sender: evt.Sender,
			Type: evt.Type.Type, StateKey: evt.StateKey, Content: marshalContent(&evt.Content),
			Timestamp: evt.Timestamp, Backfill: true,
		})
	}
	if req.MarkReadBy != "" && len(resp.EventIDs) > 0 {
		c.emit(&Event{Kind: "receipt", RoomID: roomID, Sender: req.MarkReadBy, EventID: resp.EventIDs[len(resp.EventIDs)-1]})
	}
	return resp, nil
}

func (c *Connector) GenerateDeterministicRoomID(key networkid.PortalKey) id.RoomID {
	return id.RoomID(fmt.Sprintf("!%s.%s:%s", key.ID, key.Receiver, c.Domain))
}

func (c *Connector) GenerateDeterministicEventID(roomID id.RoomID, _ networkid.PortalKey, messageID networkid.MessageID, partID networkid.PartID) id.EventID {
	data := make([]byte, 0, len(roomID)+len(messageID)+len(partID)+2)
	data = append(data, roomID...)
	data = append(data, 0)
	data = append(data, messageID...)
	data = append(data, 0)
	data = append(data, partID...)
	hash := sha256.Sum256(data)
	return id.EventID(fmt.Sprintf("$%s:%s", base64.RawURLEncoding.EncodeToString(hash[:]), c.Domain))
}

func (c *Connector) GenerateReactionEventID(roomID id.RoomID, _ *database.Message, _ networkid.UserID, _ networkid.EmojiID) id.EventID {
	return c.randomEventID()
}

func (c *Connector) ServerName() string { return c.Domain }

// ---- internals ----

func (c *Connector) randomEventID() id.EventID {
	return id.EventID(fmt.Sprintf("$%s:%s", base64.RawURLEncoding.EncodeToString(random.Bytes(32)), c.Domain))
}

func (c *Connector) intentFor(userID id.UserID, doublePuppet bool) *Intent {
	c.lock.Lock()
	defer c.lock.Unlock()
	if in, ok := c.intents[userID]; ok {
		if doublePuppet {
			in.doublePuppet = true
		}
		return in
	}
	in := &Intent{c: c, userID: userID, doublePuppet: doublePuppet}
	c.intents[userID] = in
	return in
}

func (c *Connector) storeEvent(evt *event.Event) {
	c.lock.Lock()
	c.events[evt.ID] = evt
	c.lock.Unlock()
}

// room returns the room, creating a placeholder if the bridge refers to a
// room created in a previous run (room state is in-memory only in this spike).
func (c *Connector) room(roomID id.RoomID) *Room {
	r, ok := c.rooms[roomID]
	if !ok {
		r = &Room{ID: roomID, Members: map[id.UserID]*event.MemberEventContent{}, State: map[string]*event.Event{}}
		c.rooms[roomID] = r
	}
	return r
}

// applyState records a state event. Caller holds c.lock.
func (c *Connector) applyState(r *Room, evt *event.Event) {
	key := ""
	if evt.StateKey != nil {
		key = *evt.StateKey
	}
	r.State[evt.Type.Type+"\x00"+key] = evt
	switch evt.Type {
	case event.StateRoomName:
		r.Name = evt.Content.AsRoomName().Name
	case event.StateMember:
		r.Members[id.UserID(key)] = evt.Content.AsMember()
	case event.StatePowerLevels:
		r.PowerLevels = evt.Content.AsPowerLevels()
	}
}

var ErrNotFound = errors.New("not found")
