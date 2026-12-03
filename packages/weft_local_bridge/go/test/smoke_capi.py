#!/usr/bin/env python3
"""Smoke-test libweftbridge through its C ABI, the same way Dart FFI will.

Usage: python3 test/smoke_capi.py [data_dir] [--send ROOM_ID TEXT]
Needs TG_API_ID / TG_API_HASH and an existing login in data_dir
(log in once with cmd/tgspike, which uses the same data dir layout).
"""
import ctypes, json, os, sys, time, platform

ext = {"Darwin": "dylib", "Windows": "dll"}.get(platform.system(), "so")
lib = ctypes.CDLL(os.path.join(os.path.dirname(__file__), "..", f"libweftbridge.{ext}"))
lib.wb_call.argtypes = [ctypes.c_char_p]
lib.wb_call.restype = ctypes.c_void_p
lib.wb_free.argtypes = [ctypes.c_void_p]

def call(method, **params):
    ptr = lib.wb_call(json.dumps({"method": method, "params": params}).encode())
    resp = json.loads(ctypes.string_at(ptr).decode())
    lib.wb_free(ptr)
    if "error" in resp:
        raise RuntimeError(f"{method}: {resp['error']}")
    return resp.get("result")

counts = {}
@ctypes.CFUNCTYPE(None, ctypes.c_void_p)
def on_event(ptr):
    evt = json.loads(ctypes.string_at(ptr).decode())
    lib.wb_free(ptr)  # callback owns the string
    counts[evt["kind"]] = counts.get(evt["kind"], 0) + 1
    if evt["kind"] == "timeline" and evt.get("type") == "m.room.message" and not evt.get("backfill"):
        print(f"  event: {evt['room_id']} {evt['sender']}: {evt['content'].get('body')}")
lib.wb_set_event_callback(on_event)

args = sys.argv[1:]
data_dir = args[0] if args and not args[0].startswith("--") else os.path.join(os.path.dirname(__file__), "..", "cmd", "tgspike", "data")
print("start:", call("start", data_dir=os.path.abspath(data_dir),
                     telegram_api_id=int(os.environ["TG_API_ID"]), telegram_api_hash=os.environ["TG_API_HASH"]))
who = call("whoami")
print("whoami: network=%s flows=%s logins=%s" % (who["network"]["displayname"],
      [f["id"] for f in who["login_flows"]], [(l["id"], l["name"]) for l in who["logins"]]))
try:
    call("wait_step", login_id="nope", step_id="x")
except RuntimeError as e:
    print("error path ok:", e)
chats = call("list_chats")
print(f"list_chats: {len(chats)} chats, e.g. {[c['name'] for c in chats[:5]]}")
if "--send" in args:
    i = args.index("--send")
    print("send_text:", call("send_text", room_id=args[i + 1], text=args[i + 2]))
print("listening 20s for live events (message yourself on Telegram)...")
time.sleep(20)
print("event counts:", counts)
call("stop")
print("SMOKE OK")
