#!/usr/bin/env bash
# Builds dist/mesh-macos.zip: mesh for Apple and Intel processors in one file,
# and the example services. Runs on macOS and Linux. Needs Go, Python 3 and zip.
set -euo pipefail
cd "$(dirname "$0")/.."

out=dist/mesh-macos
rm -rf "$out" "$out.zip"
mkdir -p "$out"
for arch in arm64 amd64; do
  CGO_ENABLED=0 GOOS=darwin GOARCH=$arch go build -trimpath -ldflags "${LDFLAGS:-} -s -w" -o "dist/mesh-darwin-$arch" ./cmd/mesh
done

# A universal binary is a table of the programs, followed by the programs.
# Apple's lipo does the same, but exists only on macOS.
python3 - "$out/mesh" dist/mesh-darwin-amd64 dist/mesh-darwin-arm64 <<'PY'
import struct
import sys

ALIGN = 14  # 2^14 bytes, the page size of Apple processors
target, *sources = sys.argv[1:]
programs = [open(source, "rb").read() for source in sources]
offset = 1 << ALIGN
header = struct.pack(">II", 0xCAFEBABE, len(programs))
body = b""
for program in programs:
    cpu_type, cpu_subtype = struct.unpack_from("<II", program, 4)
    header += struct.pack(">IIIII", cpu_type, cpu_subtype, offset + len(body), len(program), ALIGN)
    body += program + b"\0" * (-len(program) % (1 << ALIGN))
with open(target, "wb") as f:
    f.write(header.ljust(offset, b"\0") + body)
PY
chmod +x "$out/mesh"
cp -R examples/. scripts/agent-demo.sh "$out/"
rm -rf "$out/tests" "$out/bookings/bookings.jsonl" # for developers, and left by a run
(cd dist && zip -qr mesh-macos.zip mesh-macos)
echo "$out.zip"
