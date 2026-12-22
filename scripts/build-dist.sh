#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
if [ "$#" -eq 0 ]; then
    set -- linux/amd64 linux/arm64
fi

mkdir -p dist
for target do
    goos=${target%/*}
    goarch=${target#*/}
    case "$target" in
        ?*/?*) ;;
        *) printf 'invalid build target: %s\n' "$target" >&2; exit 1 ;;
    esac
    case "$goos$goarch" in
        *[!a-z0-9]*) printf 'invalid build target: %s\n' "$target" >&2; exit 1 ;;
    esac
    CGO_ENABLED=0 GOOS="$goos" GOARCH="$goarch" go build \
        -trimpath -ldflags "-s -w -X main.version=${VERSION:-dev}" \
        -o "dist/perilea-$goos-$goarch" ./cmd/perilea
done
