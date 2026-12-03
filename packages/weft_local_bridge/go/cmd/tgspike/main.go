// tgspike runs mautrix-telegram's network connector against an in-process
// Matrix connector (package localmatrix). No homeserver: the Telegram session
// lives on this machine, and every message is a local Matrix-shaped event.
package main

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	_ "go.mau.fi/util/dbutil/litestream" // registers the sqlite3-fk-wal driver
	"gopkg.in/yaml.v3"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-telegram/pkg/connector"

	"github.com/rigelpesit/sennit/packages/weft_local_bridge/go/localmatrix"
)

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

var (
	dataDir = flag.String("data", "./data", "directory for the bridge database and media")
	debug   = flag.Bool("debug", false, "verbose bridge logs on stderr")
	history = flag.Bool("history", false, "print backfilled (historical) messages too")
)

func main() {
	flag.Parse()
	apiID, _ := strconv.Atoi(os.Getenv("TG_API_ID"))
	apiHash := os.Getenv("TG_API_HASH")
	if apiID == 0 || apiHash == "" {
		fatal("set TG_API_ID and TG_API_HASH (get them at https://my.telegram.org/apps)")
	}

	mediaDir := filepath.Join(*dataDir, "media")
	must(os.MkdirAll(mediaDir, 0o700))

	level := zerolog.WarnLevel
	if *debug {
		level = zerolog.DebugLevel
	}
	log := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.TimeOnly}).
		Level(level).With().Timestamp().Logger()

	db, err := dbutil.NewFromConfig("tgspike", dbutil.Config{PoolConfig: dbutil.PoolConfig{
		Type:         "sqlite3-fk-wal",
		URI:          "file:" + filepath.Join(*dataDir, "bridge.db") + "?_txlock=immediate",
		MaxOpenConns: 1,
		MaxIdleConns: 1,
	}}, dbutil.ZeroLogger(log.With().Str("db_section", "main").Logger()))
	must(err)

	var bcfg bridgeconfig.BridgeConfig
	must(yaml.Unmarshal([]byte(bridgeYAML), &bcfg))
	bcfg.Backfill = bridgeconfig.BackfillConfig{Enabled: true, MaxInitialMessages: 10, MaxCatchupMessages: 200}

	tc := &connector.TelegramConnector{}
	example, cfgPtr, _ := tc.GetConfig()
	must(yaml.Unmarshal([]byte(example), cfgPtr))
	tc.Config.APIID = apiID
	tc.Config.APIHash = apiHash
	tc.Config.DeviceInfo.DeviceModel = "tgspike"
	tc.Config.DeviceInfo.AppVersion = "0.1"
	tc.Config.DeviceInfo.SystemVersion = ""
	tc.Config.SavedMessagesAvatar = "" // default points at a remote mxc we can't serve
	must(tc.ValidateConfig())

	me := id.UserID("@me:local")
	app := &app{}
	lm := localmatrix.New("local", me, mediaDir, app.onEvent, log)
	app.lm = lm

	br := bridgev2.NewBridge("", db, log, &bcfg, lm, tc, commands.NewProcessor)
	app.br = br
	app.tc = tc

	ctx, cancel := context.WithCancel(log.WithContext(context.Background()))
	defer cancel()
	must(br.Start(ctx))
	defer br.StopWithTimeout(5 * time.Second)

	user, err := br.GetUserByMXID(ctx, me)
	must(err)
	app.user = user

	if len(user.GetUserLogins()) == 0 {
		fmt.Println("No Telegram login yet.")
		if err := app.login(ctx); err != nil {
			fatal("login failed: " + err.Error())
		}
	} else {
		fmt.Println("Telegram session restored from", *dataDir)
	}
	fmt.Println("Commands: /chats, /send <n> <text>, /login, /quit")

	go app.repl(ctx, cancel)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	select {
	case <-sig:
	case <-ctx.Done():
	}
	fmt.Println("\nStopping...")
}

type app struct {
	br    *bridgev2.Bridge
	tc    *connector.TelegramConnector
	lm    *localmatrix.Connector
	user  *bridgev2.User
	in    *bufio.Reader
	rooms []id.RoomID // numbering for /send, filled by /chats
}

// onEvent is the Sink: in the real app this is where events cross into Dart.
func (a *app) onEvent(e *localmatrix.Event) {
	switch e.Kind {
	case "timeline":
		if e.Type != event.EventMessage.Type || (e.Backfill && !*history) {
			return
		}
		var msg struct {
			Body    string `json:"body"`
			MsgType string `json:"msgtype"`
		}
		_ = json.Unmarshal(e.Content, &msg)
		body := msg.Body
		if msg.MsgType != "" && msg.MsgType != string(event.MsgText) {
			body = fmt.Sprintf("[%s] %s", msg.MsgType, body)
		}
		prefix := ""
		if e.Backfill {
			prefix = "(history) "
		}
		sender := a.lm.DisplayName(e.Sender)
		if e.Sender == a.lm.UserID {
			sender = "you"
		}
		fmt.Printf("%s[%s] %s: %s\n", prefix, a.roomName(e.RoomID), sender, body)
	case "message_status":
		var st struct {
			Status string `json:"status"`
			Error  string `json:"error"`
		}
		_ = json.Unmarshal(e.Content, &st)
		if st.Status != "" && st.Status != string(event.MessageStatusSuccess) {
			fmt.Printf("! send %s: %s\n", st.Status, st.Error)
		}
	case "bridge_status":
		var st struct {
			State string `json:"state_event"`
			Error string `json:"error"`
		}
		_ = json.Unmarshal(e.Content, &st)
		fmt.Printf("* telegram: %s %s\n", st.State, st.Error)
	}
}

// chatName falls back to the other person's name for DMs, which have no room name.
func (a *app) chatName(ctx context.Context, p *bridgev2.Portal) string {
	if p.Name != "" {
		return p.Name
	}
	if p.OtherUserID != "" {
		if g, _ := a.br.GetExistingGhostByID(ctx, p.OtherUserID); g != nil && g.Name != "" {
			return g.Name
		}
	}
	return string(p.ID)
}

func (a *app) roomName(roomID id.RoomID) string {
	if name := a.lm.RoomName(roomID); name != "" {
		return name
	}
	ctx := context.Background()
	if p, _ := a.br.GetPortalByMXID(ctx, roomID); p != nil {
		return a.chatName(ctx, p)
	}
	return roomID.String()
}

func (a *app) prompt(label string) string {
	fmt.Print(label)
	line, _ := a.in.ReadString('\n')
	return strings.TrimSpace(line)
}

func (a *app) login(ctx context.Context) error {
	if a.in == nil {
		a.in = bufio.NewReader(os.Stdin)
	}
	flows := a.tc.GetLoginFlows()
	for i, f := range flows {
		fmt.Printf("  %d) %s - %s\n", i+1, f.Name.Text, f.Description.Text)
	}
	choice, _ := strconv.Atoi(a.prompt("Login method [1]: "))
	if choice < 1 || choice > len(flows) {
		choice = 1
	}
	proc, err := a.tc.CreateLogin(ctx, a.user, flows[choice-1].ID)
	if err != nil {
		return err
	}
	step, err := proc.Start(ctx)
	for err == nil {
		if step.Instructions.Text != "" {
			fmt.Println(step.Instructions.Text)
		}
		switch step.Type {
		case bridgev2.LoginStepTypeUserInput:
			input := make(map[string]string)
			for _, f := range step.UserInputParams.Fields {
				label := f.Name.Text
				if f.Type == bridgev2.LoginInputFieldTypePassword {
					label += " (input is visible)"
				}
				input[f.ID] = a.prompt(label + ": ")
			}
			step, err = proc.(bridgev2.LoginProcessUserInput).SubmitUserInput(ctx, input)
		case bridgev2.LoginStepTypeDisplayAndWait:
			p := step.DisplayAndWaitParams
			fmt.Printf("[%s] %s\n(waiting...)\n", p.Type, p.Data)
			step, err = proc.(bridgev2.LoginProcessDisplayAndWait).Wait(ctx)
		case bridgev2.LoginStepTypeComplete:
			fmt.Println("Logged in as", step.CompleteParams.UserLoginID)
			return nil
		default:
			proc.Cancel()
			return fmt.Errorf("unsupported login step type %q", step.Type)
		}
	}
	return err
}

func (a *app) repl(ctx context.Context, quit context.CancelFunc) {
	if a.in == nil {
		a.in = bufio.NewReader(os.Stdin)
	}
	for {
		line, err := a.in.ReadString('\n')
		if err != nil {
			quit()
			return
		}
		cmd, rest, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch cmd {
		case "":
		case "/quit":
			quit()
			return
		case "/login":
			if err := a.login(ctx); err != nil {
				fmt.Println("login failed:", err)
			}
		case "/chats":
			portals, err := a.br.GetAllPortalsWithMXID(ctx)
			if err != nil {
				fmt.Println("error:", err)
				continue
			}
			a.rooms = a.rooms[:0]
			for _, p := range portals {
				a.rooms = append(a.rooms, p.MXID)
				fmt.Printf("%3d  %s\n", len(a.rooms), a.chatName(ctx, p))
			}
		case "/send":
			nStr, text, _ := strings.Cut(rest, " ")
			n, _ := strconv.Atoi(nStr)
			if n < 1 || n > len(a.rooms) || text == "" {
				fmt.Println("usage: /send <n> <text>  (run /chats first)")
				continue
			}
			res := a.lm.SendText(ctx, a.rooms[n-1], text)
			if res.Error != nil {
				fmt.Println("send failed:", res.Error)
			}
		default:
			fmt.Println("unknown command")
		}
	}
}

func must(err error) {
	if err != nil {
		fatal(err.Error())
	}
}

func fatal(msg string) {
	fmt.Fprintln(os.Stderr, "error:", msg)
	os.Exit(1)
}
