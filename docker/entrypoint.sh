#!/bin/sh
# Entry point of the service image.
# Without arguments, or with flags or "function-manager", it runs events-bridge.
# Anything else is run as given. exec keeps the process as PID 1, so it receives signals.
set -eu

case "${1-}" in
  "" | -* | function-manager)
    # CONFIG_PATH is the fallback when no configuration is named.
    if [ -z "${EB_CONFIG_CONTENT:-}" ] && [ -z "${EB_CONFIG_FILE_PATH:-}" ]; then
      export EB_CONFIG_FILE_PATH="${CONFIG_PATH-}"
    fi
    exec /app/events-bridge "$@"
    ;;
  *)
    exec "$@"
    ;;
esac
