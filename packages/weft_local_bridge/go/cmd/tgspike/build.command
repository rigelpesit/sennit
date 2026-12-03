#!/bin/bash
# Double-click to build tgspike. Output goes to build.log next to this file.
cd "$(dirname "$0")"
exec > >(tee build.log) 2>&1
set -e
GOVER=go1.27.4
if command -v go >/dev/null 2>&1; then
  GO=go
else
  GO="$PWD/.go/bin/go"
  if [ ! -x "$GO" ]; then
    echo "== Downloading $GOVER (local to this folder, no sudo) =="
    mkdir -p .go
    curl -fsSL "https://go.dev/dl/$GOVER.darwin-arm64.tar.gz" | tar xz --strip-components=1 -C .go
  fi
fi
echo "== $($GO version) =="
$GO get go.mau.fi/mautrix-telegram@main
$GO mod tidy
echo "== Building =="
$GO build -o tgspike . && echo "== BUILD OK ==" || { echo "== BUILD FAILED =="; exit 1; }
