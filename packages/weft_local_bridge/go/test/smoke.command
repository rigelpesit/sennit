#!/bin/bash
# Double-click: runs the C API smoke test against libweftbridge using tgspike's data dir.
cd "$(dirname "$0")/.."
if [ -z "$TG_API_ID" ]; then read -r -p "Telegram API ID: " TG_API_ID; fi
if [ -z "$TG_API_HASH" ]; then read -r -p "Telegram API hash: " TG_API_HASH; fi
export TG_API_ID TG_API_HASH
python3 test/smoke_capi.py 2>&1 | tee test/smoke.log
echo; read -r -p "Done. Press Enter to close."
