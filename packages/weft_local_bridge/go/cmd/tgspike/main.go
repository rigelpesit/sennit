// tgspike is a terminal harness for localbridge: Telegram on-device, no
// homeserver. Same runtime the C API (cmd/libweftbridge) exposes to the app.
package main

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/rigelpesit/sennit/packages/weft_local_bridge/go/localbridge"
	"github.com/rigelpesit/sennit/packages/weft_local_bridge/go/localmatrix"
)

var (
	dataDir = flag.String("data", "./data", "directory for the bridge database and media")
	debug   = flag.Bool("debug", false, "verbose bridge logs on stderr")
	history = flag.Bool("history", false, "print backfilled (historical) messages too")
)

func main() {
	flag.Parse()
	apiID, _ := strconv.Atoi(os.Getenv("TG_API_ID"))
	a := &app{in: bufio.NewReader(os.Stdin)}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt, err := localbridge.Start(ctx, localbridge.Config{
		DataDir:         *dataDir,
		TelegramAPIID:   apiID,
		TelegramAPIHash: os.Getenv("TG_API_HASH"),
		DeviceModel:     "tgspike",
		Debug:           *debug,
	}, a.onEvent, nil)
	if err != nil {
		fatal(err.Error() + " (API ID/hash: https://my.telegram.org/apps)")
	}
	defer rt.Stop()
	a.rt = rt

	if len(rt.User.GetUserLogins()) == 0 {
		fmt.Println("No Telegram login yet.")
		if err := a.login(ctx); err != nil {
			fatal("login failed: " + err.Error())
		}
	} else {
		fmt.Println("Telegram session restored from", *dataDir)
	}
	fmt.Println("Commands: /chats, /send <n> <text>, /login, /quit")

	go a.repl(ctx, cancel)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	select {
	case <-sig:
	case <-ctx.Done():
	}
	fmt.Println("\nStopping...")
}

type app struct {
	rt    *localbridge.Runtime
	in    *bufio.Reader
	rooms []id.RoomID // numbering for /send, filled by /chats
}

func (a *app) onEvent(e *localmatrix.Event) {
	if a.rt == nil {
		return
	}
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
		sender := a.rt.LM.DisplayName(e.Sender)
		if e.Sender == a.rt.LM.UserID {
			sender = "you"
		}
		fmt.Printf("%s[%s] %s: %s\n", prefix, a.rt.RoomName(e.RoomID), sender, body)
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

func (a *app) prompt(label string) string {
	fmt.Print(label)
	line, _ := a.in.ReadString('\n')
	return strings.TrimSpace(line)
}

func (a *app) login(ctx context.Context) error {
	flows := a.rt.LoginFlows()
	for i, f := range flows {
		fmt.Printf("  %d) %s - %s\n", i+1, f.Name.Text, f.Description.Text)
	}
	choice, _ := strconv.Atoi(a.prompt("Login method [1]: "))
	if choice < 1 || choice > len(flows) {
		choice = 1
	}
	loginID, step, err := a.rt.StartLogin(ctx, flows[choice-1].ID)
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
			step, err = a.rt.SubmitStep(ctx, loginID, step.StepID, input)
		case bridgev2.LoginStepTypeDisplayAndWait:
			p := step.DisplayAndWaitParams
			fmt.Printf("[%s] %s\n(waiting...)\n", p.Type, p.Data)
			step, err = a.rt.WaitStep(ctx, loginID, step.StepID)
		case bridgev2.LoginStepTypeComplete:
			fmt.Println("Logged in as", step.CompleteParams.UserLoginID)
			return nil
		default:
			a.rt.CancelLogin(loginID)
			return fmt.Errorf("unsupported login step type %q", step.Type)
		}
	}
	return err
}

func (a *app) repl(ctx context.Context, quit context.CancelFunc) {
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
			chats, err := a.rt.Chats(ctx)
			if err != nil {
				fmt.Println("error:", err)
				continue
			}
			a.rooms = a.rooms[:0]
			for _, c := range chats {
				a.rooms = append(a.rooms, c.RoomID)
				fmt.Printf("%3d  %s\n", len(a.rooms), c.Name)
			}
		case "/send":
			nStr, text, _ := strings.Cut(rest, " ")
			n, _ := strconv.Atoi(nStr)
			if n < 1 || n > len(a.rooms) || text == "" {
				fmt.Println("usage: /send <n> <text>  (run /chats first)")
				continue
			}
			if _, err := a.rt.SendText(ctx, a.rooms[n-1], text); err != nil {
				fmt.Println("send failed:", err)
			}
		default:
			fmt.Println("unknown command")
		}
	}
}

func fatal(msg string) {
	fmt.Fprintln(os.Stderr, "error:", msg)
	os.Exit(1)
}
