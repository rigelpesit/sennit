package localmatrix

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Intent is bridgev2.MatrixAPI for one Matrix user: the bridge bot, a ghost
// (a Telegram contact) or the local user's double puppet.
type Intent struct {
	c            *Connector
	userID       id.UserID
	doublePuppet bool
}

func (in *Intent) GetMXID() id.UserID   { return in.userID }
func (in *Intent) IsDoublePuppet() bool { return in.doublePuppet }

func (in *Intent) SendMessage(ctx context.Context, roomID id.RoomID, eventType event.Type, content *event.Content, extra *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	ts := time.Now()
	evtID := in.c.randomEventID()
	if extra != nil {
		if !extra.Timestamp.IsZero() {
			ts = extra.Timestamp
		}
		if extra.MessageMeta != nil {
			evtID = in.c.GenerateDeterministicEventID(roomID, extra.MessageMeta.Room, extra.MessageMeta.ID, extra.MessageMeta.PartID)
		}
	}
	evt := &event.Event{
		Sender: in.userID, Type: eventType, Timestamp: ts.UnixMilli(),
		ID: evtID, RoomID: roomID, Content: *content,
	}
	if eventType == event.EventRedaction {
		if red, ok := content.Parsed.(*event.RedactionEventContent); ok {
			evt.Redacts = red.Redacts
		}
	}
	in.c.storeEvent(evt)
	in.c.emit(&Event{
		Kind: "timeline", RoomID: roomID, EventID: evtID, Sender: in.userID,
		Type: eventType.Type, Content: marshalContent(content), Timestamp: evt.Timestamp,
	})
	return &mautrix.RespSendEvent{EventID: evtID}, nil
}

func (in *Intent) SendState(ctx context.Context, roomID id.RoomID, eventType event.Type, stateKey string, content *event.Content, ts time.Time) (*mautrix.RespSendEvent, error) {
	if ts.IsZero() {
		ts = time.Now()
	}
	evt := &event.Event{
		Sender: in.userID, Type: eventType, StateKey: &stateKey, Timestamp: ts.UnixMilli(),
		ID: in.c.randomEventID(), RoomID: roomID, Content: *content,
	}
	in.c.lock.Lock()
	in.c.applyState(in.c.room(roomID), evt)
	in.c.lock.Unlock()
	in.c.storeEvent(evt)
	in.c.emit(&Event{
		Kind: "state", RoomID: roomID, EventID: evt.ID, Sender: in.userID, Type: eventType.Type,
		StateKey: &stateKey, Content: marshalContent(content), Timestamp: evt.Timestamp,
	})
	return &mautrix.RespSendEvent{EventID: evt.ID}, nil
}

func (in *Intent) MarkRead(ctx context.Context, roomID id.RoomID, eventID id.EventID, ts time.Time) error {
	in.c.emit(&Event{Kind: "receipt", RoomID: roomID, EventID: eventID, Sender: in.userID, Timestamp: ts.UnixMilli()})
	return nil
}

func (in *Intent) MarkUnread(ctx context.Context, roomID id.RoomID, unread bool) error {
	in.c.emit(&Event{Kind: "receipt", RoomID: roomID, Sender: in.userID, Content: marshalContent(map[string]bool{"unread": unread})})
	return nil
}

func (in *Intent) MarkTyping(ctx context.Context, roomID id.RoomID, typingType bridgev2.TypingType, timeout time.Duration) error {
	in.c.emit(&Event{Kind: "typing", RoomID: roomID, Sender: in.userID, Content: marshalContent(map[string]any{"timeout_ms": timeout.Milliseconds(), "type": typingType})})
	return nil
}

// ---- media: stored as plain files under MediaDir, addressed as mxc://<domain>/<sha256> ----

func (in *Intent) mediaPath(uri id.ContentURIString) (string, error) {
	parsed, err := id.ParseContentURI(string(uri))
	if err != nil {
		return "", err
	}
	if parsed.Homeserver != in.c.Domain {
		return "", fmt.Errorf("foreign media server %q", parsed.Homeserver)
	}
	return filepath.Join(in.c.MediaDir, filepath.Base(parsed.FileID)), nil
}

func (in *Intent) DownloadMedia(ctx context.Context, uri id.ContentURIString, file *event.EncryptedFileInfo) ([]byte, error) {
	path, err := in.mediaPath(uri)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(path)
}

func (in *Intent) DownloadMediaToFile(ctx context.Context, uri id.ContentURIString, file *event.EncryptedFileInfo, writable bool, callback func(*os.File) error) error {
	path, err := in.mediaPath(uri)
	if err != nil {
		return err
	}
	if writable {
		// Give the callback a copy so it can't corrupt the stored file.
		src, err := os.Open(path)
		if err != nil {
			return err
		}
		defer src.Close()
		tmp, err := os.CreateTemp(in.c.MediaDir, "dl-*")
		if err != nil {
			return err
		}
		defer os.Remove(tmp.Name())
		defer tmp.Close()
		if _, err = io.Copy(tmp, src); err != nil {
			return err
		}
		if _, err = tmp.Seek(0, io.SeekStart); err != nil {
			return err
		}
		return callback(tmp)
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return callback(f)
}

func (in *Intent) storeFile(path string) (id.ContentURIString, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, err = io.Copy(h, f)
	f.Close()
	if err != nil {
		return "", err
	}
	name := hex.EncodeToString(h.Sum(nil))
	if err = os.Rename(path, filepath.Join(in.c.MediaDir, name)); err != nil {
		return "", err
	}
	return id.ContentURI{Homeserver: in.c.Domain, FileID: name}.CUString(), nil
}

func (in *Intent) UploadMedia(ctx context.Context, roomID id.RoomID, data []byte, fileName, mimeType string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	tmp, err := os.CreateTemp(in.c.MediaDir, "up-*")
	if err != nil {
		return "", nil, err
	}
	_, err = tmp.Write(data)
	tmp.Close()
	if err != nil {
		os.Remove(tmp.Name())
		return "", nil, err
	}
	uri, err := in.storeFile(tmp.Name())
	return uri, nil, err
}

func (in *Intent) UploadMediaStream(ctx context.Context, roomID id.RoomID, size int64, requireFile bool, cb bridgev2.FileStreamCallback) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	tmp, err := os.CreateTemp(in.c.MediaDir, "up-*")
	if err != nil {
		return "", nil, err
	}
	res, err := cb(tmp)
	tmp.Close()
	if err != nil {
		os.Remove(tmp.Name())
		return "", nil, err
	}
	path := tmp.Name()
	if res != nil && res.ReplacementFile != "" {
		os.Remove(tmp.Name())
		path = res.ReplacementFile
	}
	uri, err := in.storeFile(path)
	return uri, nil, err
}

// ---- profiles ----

func (in *Intent) profile() *Profile {
	p, ok := in.c.profiles[in.userID]
	if !ok {
		p = &Profile{}
		in.c.profiles[in.userID] = p
	}
	return p
}

func (in *Intent) emitProfile() {
	in.c.lock.RLock()
	p := *in.c.profiles[in.userID]
	in.c.lock.RUnlock()
	in.c.emit(&Event{Kind: "profile", Sender: in.userID, Content: marshalContent(map[string]any{
		"displayname": p.Name, "avatar_url": p.AvatarURL,
	})})
}

func (in *Intent) SetDisplayName(ctx context.Context, name string) error {
	in.c.lock.Lock()
	in.profile().Name = name
	in.c.lock.Unlock()
	in.emitProfile()
	return nil
}

func (in *Intent) SetAvatarURL(ctx context.Context, avatarURL id.ContentURIString) error {
	in.c.lock.Lock()
	in.profile().AvatarURL = avatarURL
	in.c.lock.Unlock()
	in.emitProfile()
	return nil
}

func (in *Intent) SetExtraProfileMeta(ctx context.Context, data any) error { return nil }
func (in *Intent) SetProfile(ctx context.Context, data any) error          { return nil }

// ---- rooms ----

func (in *Intent) CreateRoom(ctx context.Context, req *mautrix.ReqCreateRoom) (id.RoomID, error) {
	roomID := req.BeeperLocalRoomID
	if roomID == "" {
		roomID = id.RoomID(fmt.Sprintf("!%s:%s", in.c.randomEventID()[1:13], in.c.Domain))
	}
	now := time.Now()
	in.c.lock.Lock()
	r := in.c.room(roomID)
	r.IsDirect = req.IsDirect
	if req.Name != "" {
		r.Name = req.Name
	}
	if req.PowerLevelOverride != nil {
		r.PowerLevels = req.PowerLevelOverride
	}
	r.Members[in.userID] = &event.MemberEventContent{Membership: event.MembershipJoin}
	// AutoJoinInvites is on, so invited users count as joined.
	for _, u := range append(append([]id.UserID{}, req.Invite...), req.BeeperInitialMembers...) {
		r.Members[u] = &event.MemberEventContent{Membership: event.MembershipJoin}
	}
	for _, st := range req.InitialState {
		st.RoomID = roomID
		in.c.applyState(r, st)
	}
	name, isDirect := r.Name, r.IsDirect
	in.c.lock.Unlock()

	in.c.emit(&Event{Kind: "room_created", RoomID: roomID, Sender: in.userID, Timestamp: now.UnixMilli(),
		Content: marshalContent(map[string]any{"name": name, "is_direct": isDirect, "topic": req.Topic})})
	for _, st := range req.InitialState {
		in.c.emit(&Event{Kind: "state", RoomID: roomID, Sender: in.userID, Type: st.Type.Type,
			StateKey: st.StateKey, Content: marshalContent(&st.Content), Timestamp: now.UnixMilli()})
	}
	return roomID, nil
}

func (in *Intent) DeleteRoom(ctx context.Context, roomID id.RoomID, puppetsOnly bool) error {
	in.c.lock.Lock()
	delete(in.c.rooms, roomID)
	in.c.lock.Unlock()
	in.c.emit(&Event{Kind: "room_deleted", RoomID: roomID})
	return nil
}

func (in *Intent) setMembership(roomID id.RoomID, membership event.Membership) {
	in.c.lock.Lock()
	r := in.c.room(roomID)
	prev, ok := r.Members[in.userID]
	r.Members[in.userID] = &event.MemberEventContent{Membership: membership}
	in.c.lock.Unlock()
	if !ok || prev.Membership != membership {
		key := in.userID.String()
		in.c.emit(&Event{Kind: "state", RoomID: roomID, Sender: in.userID, Type: event.StateMember.Type, StateKey: &key,
			Content: marshalContent(map[string]any{"membership": membership})})
	}
}

func (in *Intent) EnsureJoined(ctx context.Context, roomID id.RoomID, params ...bridgev2.EnsureJoinedParams) error {
	in.setMembership(roomID, event.MembershipJoin)
	return nil
}

func (in *Intent) EnsureInvited(ctx context.Context, roomID id.RoomID, userID id.UserID) error {
	in.c.intentFor(userID, false).setMembership(roomID, event.MembershipJoin)
	return nil
}

func (in *Intent) TagRoom(ctx context.Context, roomID id.RoomID, tag event.RoomTag, isTagged bool) error {
	in.c.emit(&Event{Kind: "tag", RoomID: roomID, Sender: in.userID, Content: marshalContent(map[string]any{"tag": tag, "tagged": isTagged})})
	return nil
}

func (in *Intent) MuteRoom(ctx context.Context, roomID id.RoomID, until time.Time) error {
	in.c.emit(&Event{Kind: "mute", RoomID: roomID, Sender: in.userID, Content: marshalContent(map[string]any{"until": until.UnixMilli()})})
	return nil
}

func (in *Intent) GetEvent(ctx context.Context, roomID id.RoomID, eventID id.EventID) (*event.Event, error) {
	in.c.lock.RLock()
	defer in.c.lock.RUnlock()
	if evt, ok := in.c.events[eventID]; ok {
		return evt, nil
	}
	return nil, ErrNotFound
}
