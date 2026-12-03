#!/bin/bash
# Double-click to run tgspike. Asks for your Telegram API ID/hash (from my.telegram.org/apps).
cd "$(dirname "$0")"
if [ -z "$TG_API_ID" ]; then read -r -p "Telegram API ID: " TG_API_ID; fi
if [ -z "$TG_API_HASH" ]; then read -r -p "Telegram API hash: " TG_API_HASH; fi
export TG_API_ID TG_API_HASH
# Bridge logs (warnings and up) go to bridge.log; the chat itself stays in this window.
./tgspike "$@" 2> >(tee -a bridge.log >&2)
echo; read -r -p "tgspike exited. Press Enter to close."
