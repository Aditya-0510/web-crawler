#!/bin/sh
# Writes the runtime configuration consumed by the SPA before nginx starts, so
# the API base URL is an environment variable rather than a build-time constant.
set -eu

CONFIG_FILE=/usr/share/nginx/html/config.js
API_BASE_URL="${API_BASE_URL:-}"

cat > "$CONFIG_FILE" <<EOF
window.__APP_CONFIG__ = {
  apiBaseUrl: "${API_BASE_URL}",
};
EOF

echo "ui: API base URL = '${API_BASE_URL:-(same origin, proxied by nginx)}'"

exec "$@"
