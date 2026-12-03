#!/bin/bash
# Double-click (macOS) or run: builds cmd/tgspike and libweftbridge, then the C API smoke test if asked.
cd "$(dirname "$0")"
exec > >(tee build.log) 2>&1
set -e
GOVER=go1.27.4
if command -v go >/dev/null 2>&1; then GO=go; else
  GO="$PWD/.go/bin/go"
  if [ ! -x "$GO" ]; then
    case "$(uname -s)-$(uname -m)" in
      Darwin-arm64) PLAT=darwin-arm64;; Darwin-x86_64) PLAT=darwin-amd64;;
      Linux-aarch64) PLAT=linux-arm64;; *) PLAT=linux-amd64;;
    esac
    echo "== Downloading $GOVER ($PLAT) into .go (no sudo) =="
    mkdir -p .go && curl -fsSL "https://go.dev/dl/$GOVER.$PLAT.tar.gz" | tar xz --strip-components=1 -C .go
  fi
fi
echo "== $($GO version) =="
# Files copied in from Claude's workspace can arrive non-writable on macOS; make our own writable copies.
chmod -R u+w . 2>/dev/null || true
for f in go.mod go.sum; do cp "$f" "$f.tmp" && mv -f "$f.tmp" "$f"; done
$GO mod tidy
case "$(uname -s)" in Darwin) EXT=dylib;; *) EXT=so;; esac
echo "== Building cmd/tgspike =="
$GO build -o cmd/tgspike/tgspike ./cmd/tgspike
echo "== Building libweftbridge.$EXT =="
$GO build -buildmode=c-shared -o libweftbridge.$EXT ./cmd/libweftbridge
$GO vet ./... || echo "== vet reported issues (non-fatal) =="
echo "== BUILD OK =="
