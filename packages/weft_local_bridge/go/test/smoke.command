#!/bin/bash
# Double-click: runs the C API smoke test against libweftbridge using tgspike's data dir.
cd "$(dirname "$0")/.."
python3 test/smoke_capi.py 2>&1 | tee test/smoke.log
echo; read -r -p "Done. Press Enter to close."
