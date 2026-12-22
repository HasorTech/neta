#!/bin/sh
exec /bin/sh "$(dirname "$0")/build-transport.sh" "${1:-}" udp
