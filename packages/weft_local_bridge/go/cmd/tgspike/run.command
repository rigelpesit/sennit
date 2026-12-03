#!/bin/bash
# Double-click to run tgspike (build first with ../../build.command).
cd "$(dirname "$0")"
./tgspike "$@" 2> >(tee -a bridge.log >&2)
echo; read -r -p "tgspike exited. Press Enter to close."
