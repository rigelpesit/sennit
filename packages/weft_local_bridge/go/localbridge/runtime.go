// Package localbridge wires a mautrix network connector (Telegram for now) to
// the in-process localmatrix connector, and exposes what an app needs: login
// steps, chat listing, sending and an event stream. Both the CLI harness and
// the C API (cmd/libweftbridge) sit on top of it.
package localbridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/rs/xid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	_ "go.mau.fi/util/dbutil/litestream" // registers the sqlite3-fk-wal driver
	"gopkg.in/yaml.v3"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-telegram/pkg/connector"

	"github.com/rigelpesit/sennit/packages/weft_local_bridge/go/localmatrix"
)

type Config struct {
	DataDir string `json:"data_dir"`
	// Leave both empty to use TG_APP_ID/TG_APP_HASH or the credentials file.
	TelegramAPIID   int    `json:"telegram_api_id"`
	TelegramAPIHash string `json:"telegram_api_hash"`
	DeviceModel     string `json:"device_model,omitempty"`
	Debug           bool   `json:"debug,omitempty"`
}

const bridgeYAML = `
command_prefix: "!tg"
personal_filtering_spaces: false
private_chat_portal_meta: true
split_portals: false
bridge_status_notices: none
unknown_error_max_auto_reconnects: 10
tag_only_on_create: true
mute_only_on_create: true
portal_event_buffer: 64
kick_matrix_users: false
permissions:
  "*": admin
`

// LocalUser is the Matrix ID of the person using the app.
const LocalUser = id.UserID("@me:local")

var (
	ErrUnknownLogin = errors.New("unknown or finished login process")
	ErrWrongStep    = errors.New("step_id does not match the current step")
	ErrWrongType    = errors.New("current step does not accept this action")
)

type Runtime struct {
	Bridge *bridgev2.Bridge
	TG     *connector.TelegramConnector
	LM     *localmatrix.Connector
	User   *bridgev2.User
	Log    zerolog.Logger

	loginsLock sync.Mutex
	logins     map[string]*loginProc

	history *history
}

type loginProc struct {
	lock sync.Mutex
	proc bridgev2.LoginProcess
	step *bridgev2.LoginStep
	// override is the account being signed in again, if any.
	override *bridgev2.UserLogin
}

// Start opens (or creates) the bridge database under cfg.DataDir, starts the
// bridge and reconnects any existing logins. Events go to sink; logs to logOut.
func Start(ctx context.Context, cfg Config, sink localmatrix.Sink, logOut io.Writer) (*Runtime, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("data_dir is required")
	}
	if err := fillTelegramCredentials(&cfg); err != nil {
		return nil, err
	}
	mediaDir := filepath.Join(cfg.DataDir, "media")
	if err := os.MkdirAll(mediaDir, 0o700); err != nil {
		return nil, err
	}
	if logOut == nil {
		logOut = os.Stderr
	}
	level := zerolog.WarnLevel
	if cfg.Debug {
		level = zerolog.DebugLevel
	}
	log := zerolog.New(zerolog.ConsoleWriter{Out: logOut, TimeFormat: time.TimeOnly, NoColor: logOut != os.Stderr}).
		Level(level).With().Timestamp().Logger()

	db, err := dbutil.NewFromConfig("weft_local_bridge", dbutil.Config{PoolConfig: dbutil.PoolConfig{
		Type:         "sqlite3-fk-wal",
		URI:          "file:" + filepath.Join(cfg.DataDir, "bridge.db") + "?_txlock=immediate",
		MaxOpenConns: 1,
		MaxIdleConns: 1,
	}}, dbutil.ZeroLogger(log.With().Str("db_section", "main").Logger()))
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}

	var bcfg bridgeconfig.BridgeConfig
	if err = yaml.Unmarshal([]byte(bridgeYAML), &bcfg); err != nil {
		return nil, err
	}
	bcfg.Backfill = bridgeconfig.BackfillConfig{Enabled: true, MaxInitialMessages: 10, MaxCatchupMessages: 200}

	tc := &connector.TelegramConnector{}
	example, cfgPtr, _ := tc.GetConfig()
	if err = yaml.Unmarshal([]byte(example), cfgPtr); err != nil {
		return nil, err
	}
	tc.Config.APIID = cfg.TelegramAPIID
	tc.Config.APIHash = cfg.TelegramAPIHash
	tc.Config.DeviceInfo.DeviceModel = cfg.DeviceModel
	if tc.Config.DeviceInfo.DeviceModel == "" {
		tc.Config.DeviceInfo.DeviceModel = "weft_local_bridge"
	}
	tc.Config.DeviceInfo.AppVersion = "0.1"
	tc.Config.DeviceInfo.SystemVersion = ""
	tc.Config.SavedMessagesAvatar = "" // default points at a remote mxc we can't serve
	if err = tc.ValidateConfig(); err != nil {
		return nil, err
	}

	hist, err := openHistory(ctx, cfg.DataDir, log)
	if err != nil {
		return nil, fmt.Errorf("open history: %w", err)
	}
	lm := localmatrix.New("local", LocalUser, mediaDir, hist.wrap(sink), log)
	br := bridgev2.NewBridge("", db, log, &bcfg, lm, tc, commands.NewProcessor)
	if err = br.Start(ctx); err != nil {
		hist.db.Close()
		return nil, fmt.Errorf("start bridge: %w", err)
	}
	user, err := br.GetUserByMXID(ctx, LocalUser)
	if err != nil {
		br.StopWithTimeout(5 * time.Second)
		hist.db.Close()
		return nil, err
	}
	return &Runtime{
		Bridge: br, TG: tc, LM: lm, User: user, Log: log, history: hist,
		logins: make(map[string]*loginProc),
	}, nil
}

func (r *Runtime) Stop() {
	r.loginsLock.Lock()
	for id, lp := range r.logins {
		lp.proc.Cancel()
		delete(r.logins, id)
	}
	r.loginsLock.Unlock()
	r.Bridge.StopWithTimeout(5 * time.Second)
	r.history.db.Close()
}

// ---- logins (same model as the bridgev2 provisioning API) ----

func (r *Runtime) LoginFlows() []bridgev2.LoginFlow { return r.TG.GetLoginFlows() }

// StartLogin begins flowID. A non-empty reloginID signs that existing account
// in again, which keeps its chats.
func (r *Runtime) StartLogin(ctx context.Context, flowID, reloginID string) (string, *bridgev2.LoginStep, error) {
	var override *bridgev2.UserLogin
	if reloginID != "" {
		var err error
		if override, err = r.userLogin(ctx, reloginID); err != nil {
			return "", nil, err
		}
	}
	proc, err := r.TG.CreateLogin(ctx, r.User, flowID)
	if err != nil {
		return "", nil, err
	}
	var step *bridgev2.LoginStep
	if p, ok := proc.(bridgev2.LoginProcessWithOverride); ok && override != nil {
		step, err = p.StartWithOverride(ctx, override)
	} else {
		step, err = proc.Start(ctx)
	}
	if err != nil {
		proc.Cancel()
		return "", nil, err
	}
	loginID := xid.New().String()
	if step.Type == bridgev2.LoginStepTypeComplete {
		r.dropOverridden(ctx, override, step)
	} else {
		r.loginsLock.Lock()
		r.logins[loginID] = &loginProc{proc: proc, step: step, override: override}
		r.loginsLock.Unlock()
	}
	return loginID, step, nil
}

// dropOverridden removes the account a relogin was for when the person signed
// in to a different one instead, as the provisioning API does.
func (r *Runtime) dropOverridden(ctx context.Context, override *bridgev2.UserLogin, step *bridgev2.LoginStep) {
	if override == nil || override.ID == step.CompleteParams.UserLoginID {
		return
	}
	override.Delete(ctx, status.BridgeState{
		StateEvent: status.StateLoggedOut,
		Reason:     "LOGIN_OVERRIDDEN",
	}, bridgev2.DeleteOpts{LogoutRemote: true})
}

func (r *Runtime) getLogin(loginID, stepID string) (*loginProc, error) {
	r.loginsLock.Lock()
	lp, ok := r.logins[loginID]
	r.loginsLock.Unlock()
	if !ok {
		return nil, ErrUnknownLogin
	}
	lp.lock.Lock()
	if stepID != "" && lp.step.StepID != stepID {
		lp.lock.Unlock()
		return nil, ErrWrongStep
	}
	return lp, nil // returned locked
}

func (r *Runtime) finishStep(ctx context.Context, loginID string, lp *loginProc, step *bridgev2.LoginStep, err error) (*bridgev2.LoginStep, error) {
	if err != nil {
		lp.lock.Unlock()
		r.CancelLogin(loginID)
		return nil, err
	}
	lp.step = step
	lp.lock.Unlock()
	if step.Type == bridgev2.LoginStepTypeComplete {
		r.loginsLock.Lock()
		delete(r.logins, loginID)
		r.loginsLock.Unlock()
		r.dropOverridden(ctx, lp.override, step)
	}
	return step, nil
}

// SubmitStep answers a user_input or cookies step.
func (r *Runtime) SubmitStep(ctx context.Context, loginID, stepID string, input map[string]string) (*bridgev2.LoginStep, error) {
	lp, err := r.getLogin(loginID, stepID)
	if err != nil {
		return nil, err
	}
	var step *bridgev2.LoginStep
	switch lp.step.Type {
	case bridgev2.LoginStepTypeUserInput:
		p, ok := lp.proc.(bridgev2.LoginProcessUserInput)
		if !ok {
			lp.lock.Unlock()
			return nil, ErrWrongType
		}
		step, err = p.SubmitUserInput(ctx, input)
	case bridgev2.LoginStepTypeCookies:
		p, ok := lp.proc.(bridgev2.LoginProcessCookies)
		if !ok {
			lp.lock.Unlock()
			return nil, ErrWrongType
		}
		step, err = p.SubmitCookies(ctx, input)
	default:
		lp.lock.Unlock()
		return nil, ErrWrongType
	}
	return r.finishStep(ctx, loginID, lp, step, err)
}

// WaitStep blocks until a display_and_wait step (e.g. a QR code) moves on.
func (r *Runtime) WaitStep(ctx context.Context, loginID, stepID string) (*bridgev2.LoginStep, error) {
	lp, err := r.getLogin(loginID, stepID)
	if err != nil {
		return nil, err
	}
	p, ok := lp.proc.(bridgev2.LoginProcessDisplayAndWait)
	if !ok || lp.step.Type != bridgev2.LoginStepTypeDisplayAndWait {
		lp.lock.Unlock()
		return nil, ErrWrongType
	}
	step, err := p.Wait(ctx)
	return r.finishStep(ctx, loginID, lp, step, err)
}

func (r *Runtime) CancelLogin(loginID string) {
	r.loginsLock.Lock()
	lp, ok := r.logins[loginID]
	delete(r.logins, loginID)
	r.loginsLock.Unlock()
	if ok {
		lp.proc.Cancel()
	}
}

func (r *Runtime) Logout(ctx context.Context, userLoginID string) error {
	ul, err := r.userLogin(ctx, userLoginID)
	if err != nil {
		return err
	}
	ul.Logout(ctx)
	return nil
}

func (r *Runtime) userLogin(ctx context.Context, userLoginID string) (*bridgev2.UserLogin, error) {
	ul, err := r.Bridge.GetExistingUserLoginByID(ctx, networkid.UserLoginID(userLoginID))
	if err != nil {
		return nil, err
	}
	if ul == nil || ul.UserMXID != LocalUser {
		return nil, ErrUnknownLogin
	}
	return ul, nil
}

// ---- chats ----

type Chat struct {
	RoomID      id.RoomID          `json:"room_id"`
	Name        string             `json:"name"`
	IsDM        bool               `json:"is_dm"`
	OtherUserID id.UserID          `json:"other_user_id,omitempty"`
	PortalID    networkid.PortalID `json:"portal_id"`
	// The other person in a DM, as the network describes them: their name,
	// and identifiers such as "tel:+4917…" that let the app merge them with
	// the same person elsewhere.
	OtherUserName        string       `json:"other_user_name,omitempty"`
	OtherUserIdentifiers []string     `json:"other_user_identifiers,omitempty"`
	LastMessage          *StoredEvent `json:"last_message,omitempty"`
	Unread               int          `json:"unread"`
}

func (r *Runtime) Chats(ctx context.Context) ([]Chat, error) {
	portals, err := r.Bridge.GetAllPortalsWithMXID(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Chat, 0, len(portals))
	for _, p := range portals {
		c := Chat{RoomID: p.MXID, Name: r.ChatName(ctx, p), PortalID: p.ID}
		if p.OtherUserID != "" {
			c.IsDM = true
			c.OtherUserID = r.LM.FormatGhostMXID(p.OtherUserID)
			if g, _ := r.Bridge.GetExistingGhostByID(ctx, p.OtherUserID); g != nil {
				c.OtherUserName = g.Name
				c.OtherUserIdentifiers = g.Identifiers
			}
		}
		if c.LastMessage, err = r.history.lastMessage(ctx, p.MXID); err != nil {
			return nil, err
		}
		if c.LastMessage != nil {
			c.LastMessage.SenderName = r.LM.DisplayName(c.LastMessage.Sender)
		}
		if c.Unread, err = r.history.unread(ctx, p.MXID); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

// ChatName falls back to the other person's name for DMs, which have no room name.
func (r *Runtime) ChatName(ctx context.Context, p *bridgev2.Portal) string {
	if p.Name != "" {
		return p.Name
	}
	if p.OtherUserID != "" {
		if g, _ := r.Bridge.GetExistingGhostByID(ctx, p.OtherUserID); g != nil && g.Name != "" {
			return g.Name
		}
	}
	return string(p.ID)
}

func (r *Runtime) RoomName(roomID id.RoomID) string {
	if name := r.LM.RoomName(roomID); name != "" {
		return name
	}
	ctx := context.Background()
	if p, _ := r.Bridge.GetPortalByMXID(ctx, roomID); p != nil {
		return r.ChatName(ctx, p)
	}
	return roomID.String()
}

func (r *Runtime) SendText(ctx context.Context, roomID id.RoomID, text string) (id.EventID, error) {
	evtID, res := r.LM.SendText(ctx, roomID, text)
	if res.Error != nil {
		return evtID, res.Error
	}
	return evtID, nil
}

// Messages returns up to limit events of roomID older than before (a
// millisecond timestamp; 0 for the newest), newest first.
func (r *Runtime) Messages(ctx context.Context, roomID id.RoomID, before int64, limit int) ([]StoredEvent, error) {
	events, err := r.history.events(ctx, roomID, before, limit)
	for i := range events {
		events[i].SenderName = r.LM.DisplayName(events[i].Sender)
	}
	return events, err
}

// MarkRead records that the person has read roomID up to its newest event.
// The read marker is kept on this device; it is not sent to the network yet.
func (r *Runtime) MarkRead(ctx context.Context, roomID id.RoomID) error {
	return r.history.markRead(ctx, roomID)
}
