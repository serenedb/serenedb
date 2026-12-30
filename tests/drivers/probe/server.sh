#!/bin/bash
setting=$(cat "$(dirname "$PROBE_SERVER")/setting" 2>/dev/null)
[[ $setting != SIX_* ]] || export "$setting"
exec "$PROBE_SERVER" "$@"
