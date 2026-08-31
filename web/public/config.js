// Runtime configuration, rewritten by the container entrypoint from the
// API_BASE_URL environment variable. An empty base URL means "same origin",
// which is what the bundled nginx reverse proxy provides.
window.__APP_CONFIG__ = {
  apiBaseUrl: '',
};
