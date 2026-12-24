#!/bin/sh
IFS= read -r message || exit 1
printf 'echo:%s\n' "$message"
printf 'done\n' >&2
