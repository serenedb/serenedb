#!/bin/bash
# server.sh: starts the program of the side; what it says goes into a file of its own as well
[[ -z ${PROBE_LOG:-} ]] || exec > >(tee -a "$PROBE_LOG") 2>&1
exec "$PROBE_SERVER" "$@"
