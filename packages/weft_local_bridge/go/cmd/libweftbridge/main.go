// libweftbridge is the C ABI over localbridge, built with
//
//	go build -buildmode=c-shared -o libweftbridge.<so|dylib|dll> ./cmd/libweftbridge
//
// The surface is deliberately tiny so the Dart side is one small FFI file:
//
//	void  wb_set_event_callback(void (*cb)(char* json));
//	char* wb_call(const char* request_json);
//	void  wb_free(char* p);
//
// wb_call takes {"method": "...", "params": {...}} and returns
// {"result": ...} or {"error": {"message": "...", "code": "..."}}.
// Some methods block (start, wait_step, submit_step), so call it off the UI
// thread (a Dart background isolate).
//
// Events are delivered one at a time, in order, from a single Go thread. The
// callback OWNS the string it receives and must release it with wb_free; this
// lets Dart use NativeCallable.listener, which runs the callback later. The
// callback must not call wb_set_event_callback. Pass NULL to unregister.
//
// Methods:
//
//	start         {data_dir, telegram_api_id?, telegram_api_hash?, device_model?, debug?}
//	              (without the credentials: see localbridge/credentials.go)
//	stop          {}
//	whoami        {}                                   -> provisioning v3 whoami shape
//	start_login   {flow_id, relogin_id?}               -> v3 login step (with login_id)
//	submit_step   {login_id, step_id, input: {..}}     -> v3 login step
//	wait_step     {login_id, step_id}                  -> v3 login step
//	cancel_login  {login_id}
//	logout        {login_id}                           (a user_login_id from whoami)
//	list_chats    {}                                   -> [{room_id, name, is_dm, ...}]
//	send_text     {room_id, text}                      -> {event_id}
//	list_messages {room_id, before?, limit?}           -> [{event_id, sender, sender_name, is_own, type, content, ts}], newest first
//	mark_read     {room_id}
package main

/*
#include <stdlib.h>
typedef void (*wb_event_cb)(char* json);
static inline void wb_invoke(wb_event_cb cb, char* json) { cb(json); }
*/
import "C"

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"unsafe"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/id"

	"github.com/rigelpesit/sennit/packages/weft_local_bridge/go/localbridge"
	"github.com/rigelpesit/sennit/packages/weft_local_bridge/go/localmatrix"
)

var (
	lock    sync.Mutex
	rt      *localbridge.Runtime
	rtStop  context.CancelFunc
	logFile *os.File

	cbLock sync.RWMutex
	cb     C.wb_event_cb

	events = make(chan []byte, 4096)
)

func init() {
	go deliverEvents()
}

// deliverEvents hands events to the host one by one, in order.
func deliverEvents() {
	for data := range events {
		// Held across the call, so that once wb_set_event_callback returns the
		// previous callback is not running and the host may release it.
		cbLock.RLock()
		if cb != nil {
			C.wb_invoke(cb, C.CString(string(data))) // host frees with wb_free
		}
		cbLock.RUnlock()
	}
}

func sink(e *localmatrix.Event) {
	data, err := json.Marshal(e)
	if err != nil {
		return
	}
	select {
	case events <- data:
	default:
		// The host isn't keeping up; drop rather than stall the bridge.
	}
}

//export wb_set_event_callback
func wb_set_event_callback(f C.wb_event_cb) {
	cbLock.Lock()
	cb = f
	cbLock.Unlock()
}

//export wb_free
func wb_free(p *C.char) {
	C.free(unsafe.Pointer(p))
}

//export wb_call
func wb_call(req *C.char) *C.char {
	var request struct {
		Method string         `json:"method"`
		Params jsontext.Value `json:"params"`
	}
	var result any
	err := json.Unmarshal([]byte(C.GoString(req)), &request)
	if err == nil {
		result, err = dispatch(request.Method, request.Params)
	}
	var resp any
	if err != nil {
		resp = map[string]any{"error": map[string]string{"message": err.Error(), "code": errorCode(err)}}
	} else {
		resp = map[string]any{"result": result}
	}
	data, mErr := json.Marshal(resp)
	if mErr != nil {
		data = fmt.Appendf(nil, `{"error":{"message":%q,"code":"INTERNAL"}}`, mErr.Error())
	}
	return C.CString(string(data))
}

func errorCode(err error) string {
	// The network's own code (FI.MAU.TELEGRAM.…), as the provisioning API sends.
	if respErr, ok := errors.AsType[bridgev2.RespError](err); ok && respErr.ErrCode != "" {
		return respErr.ErrCode
	}
	switch {
	case errors.Is(err, errNotStarted):
		return "NOT_STARTED"
	case errors.Is(err, localbridge.ErrUnknownLogin):
		return "UNKNOWN_LOGIN"
	case errors.Is(err, localbridge.ErrWrongStep):
		return "WRONG_STEP"
	case errors.Is(err, localbridge.ErrWrongType):
		return "WRONG_STEP_TYPE"
	default:
		return "ERROR"
	}
}

var errNotStarted = errors.New("bridge not started")

func params[T any](raw jsontext.Value) (T, error) {
	var p T
	if len(raw) == 0 {
		return p, nil
	}
	err := json.Unmarshal(raw, &p)
	return p, err
}

func runtime() (*localbridge.Runtime, error) {
	lock.Lock()
	defer lock.Unlock()
	if rt == nil {
		return nil, errNotStarted
	}
	return rt, nil
}

func dispatch(method string, raw jsontext.Value) (any, error) {
	ctx := context.Background()
	switch method {
	case "start":
		cfg, err := params[localbridge.Config](raw)
		if err != nil {
			return nil, err
		}
		return nil, start(cfg)
	case "stop":
		lock.Lock()
		defer lock.Unlock()
		if rt != nil {
			rt.Stop()
			rtStop()
			rt = nil
		}
		if logFile != nil {
			logFile.Close()
			logFile = nil
		}
		return nil, nil
	}

	r, err := runtime()
	if err != nil {
		return nil, err
	}
	switch method {
	case "whoami":
		return r.Whoami(), nil
	case "start_login":
		p, err := params[struct {
			FlowID    string `json:"flow_id"`
			ReloginID string `json:"relogin_id"`
		}](raw)
		if err != nil {
			return nil, err
		}
		loginID, step, err := r.StartLogin(ctx, p.FlowID, p.ReloginID)
		if err != nil {
			return nil, err
		}
		return localbridge.ToWireStep(loginID, step), nil
	case "submit_step":
		p, err := params[struct {
			LoginID string            `json:"login_id"`
			StepID  string            `json:"step_id"`
			Input   map[string]string `json:"input"`
		}](raw)
		if err != nil {
			return nil, err
		}
		step, err := r.SubmitStep(ctx, p.LoginID, p.StepID, p.Input)
		if err != nil {
			return nil, err
		}
		return localbridge.ToWireStep(p.LoginID, step), nil
	case "wait_step":
		p, err := params[struct {
			LoginID string `json:"login_id"`
			StepID  string `json:"step_id"`
		}](raw)
		if err != nil {
			return nil, err
		}
		step, err := r.WaitStep(ctx, p.LoginID, p.StepID)
		if err != nil {
			return nil, err
		}
		return localbridge.ToWireStep(p.LoginID, step), nil
	case "cancel_login":
		p, err := params[struct {
			LoginID string `json:"login_id"`
		}](raw)
		if err != nil {
			return nil, err
		}
		r.CancelLogin(p.LoginID)
		return nil, nil
	case "logout":
		p, err := params[struct {
			LoginID string `json:"login_id"`
		}](raw)
		if err != nil {
			return nil, err
		}
		return nil, r.Logout(ctx, p.LoginID)
	case "list_chats":
		return r.Chats(ctx)
	case "send_text":
		p, err := params[struct {
			RoomID id.RoomID `json:"room_id"`
			Text   string    `json:"text"`
		}](raw)
		if err != nil {
			return nil, err
		}
		evtID, err := r.SendText(ctx, p.RoomID, p.Text)
		if err != nil {
			return nil, err
		}
		return map[string]id.EventID{"event_id": evtID}, nil
	case "list_messages":
		p, err := params[struct {
			RoomID id.RoomID `json:"room_id"`
			Before int64     `json:"before"`
			Limit  int       `json:"limit"`
		}](raw)
		if err != nil {
			return nil, err
		}
		return r.Messages(ctx, p.RoomID, p.Before, p.Limit)
	case "mark_read":
		p, err := params[struct {
			RoomID id.RoomID `json:"room_id"`
		}](raw)
		if err != nil {
			return nil, err
		}
		return nil, r.MarkRead(ctx, p.RoomID)
	default:
		return nil, fmt.Errorf("unknown method %q", method)
	}
}

func start(cfg localbridge.Config) error {
	lock.Lock()
	defer lock.Unlock()
	if rt != nil {
		return errors.New("already started")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(cfg.DataDir, "bridge.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	r, err := localbridge.Start(ctx, cfg, sink, f)
	if err != nil {
		cancel()
		f.Close()
		return err
	}
	rt, rtStop, logFile = r, cancel, f
	return nil
}

func main() {}
