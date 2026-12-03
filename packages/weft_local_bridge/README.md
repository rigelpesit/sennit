# weft_local_bridge

On-device bridges: run mautrix **bridgev2 network connectors** (Telegram first)
inside the app, with no homeserver. The networks that support it log in from
the device and keep working when the homeserver is down. Their chats still
merge with bridged chats through Sennit's identity graph.

> Status: **experimental, fork-only.** The Go side works (see `cmd/tgspike`);
> the Dart/FFI side doesn't exist yet.

## How it works

mautrix-go's bridgev2 splits a bridge into a `NetworkConnector` (Telegram,
Meta, WhatsApp, …) and a `MatrixConnector` (how the bridge core reaches
Matrix). The usual `MatrixConnector` is an appservice talking to a homeserver.
`go/localmatrix` is a replacement that runs in-process:

- rooms, members and power levels live in memory
- media is stored as files and addressed as `mxc://<local>/<sha256>`
- every Matrix-shaped event goes to a `Sink func(*Event)`, a flat struct that serialises to JSON and is ready to cross FFI
- outgoing messages are injected with `Bridge.QueueMatrixEvent`, as if a homeserver had delivered them

```
Telegram ⇄ mautrix-telegram NetworkConnector ⇄ bridgev2 core ⇄ localmatrix ⇄ (FFI) ⇄ Sennit
```

## Layout

| Path | What |
|---|---|
| `go/localmatrix/` | In-process `bridgev2.MatrixConnector` + `MatrixAPI` |
| `go/cmd/tgspike/` | CLI test harness: Telegram login, `/chats`, live messages, `/send` |

## Run the harness

Needs Go 1.26+ and a C compiler (SQLite via cgo).

```bash
cd packages/weft_local_bridge/go/cmd/tgspike
go build -o tgspike .
TG_API_ID=… TG_API_HASH=… ./tgspike      # API ID/hash from https://my.telegram.org/apps
```

On macOS, double-click `build.command` and then `run.command`.

Verified on macOS arm64 (2026-12-03): login, chat sync with history and
media, live incoming messages and sending all work.

## Plan

1. **C API**: `go build -buildmode=c-shared` exposing start/stop, login steps, send and an event callback (JSON).
2. **Dart FFI**: implement `weft_bridges`' `BridgeLoginBackend` over it, so the existing bridge-login UI works unchanged.
3. **`LocalChatSource`**: extract an interface from `MatrixChatRepository`'s SMS special-casing (about 14 call sites), move SMS onto it, then add the local bridge as a second source.
4. **Platforms**: desktop first, then Android (foreground service, per-ABI builds).

## Licensing

mautrix-go and mautrix-telegram are AGPL-3.0, as is Sennit. Sennit's
trademark terms require a published fork to use its own name and icon, so
rename before shipping builds.
