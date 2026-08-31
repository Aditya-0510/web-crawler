# Web UI: built with Vite, served by nginx, which also reverse-proxies /api to
# the Go REST API so the bundle can use same-origin relative URLs.

FROM node:22-alpine AS builder

WORKDIR /app

# Dependencies are their own layer so source edits do not reinstall them.
COPY package.json package-lock.json* ./
RUN npm install --no-audit --no-fund

COPY . .
RUN npm run build

FROM nginx:1.27-alpine AS runtime

RUN apk add --no-cache wget

COPY --from=builder /app/dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY docker-entrypoint.sh /docker-entrypoint-ui.sh
RUN chmod +x /docker-entrypoint-ui.sh

EXPOSE 80

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=5 \
  CMD wget -q -O - http://127.0.0.1/healthz || exit 1

ENTRYPOINT ["/docker-entrypoint-ui.sh"]
CMD ["nginx", "-g", "daemon off;"]
