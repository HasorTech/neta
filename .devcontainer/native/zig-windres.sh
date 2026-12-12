#!/bin/sh
set -eu

# OpenSSL's MinGW makefiles use windres syntax. Zig's resource compiler uses /fo.
remaining=$#
while [ "$remaining" -gt 0 ]; do
    argument="$1"
    shift
    case "$argument" in
        -o) argument=/fo ;;
    esac
    set -- "$@" "$argument"
    remaining=$((remaining - 1))
done

exec /opt/zig/zig rc /:auto-includes gnu "$@"
