# syntax=docker/dockerfile:1
# Build context: repository root.  docker build -f services/mcp-tools/Dockerfile .
FROM node:24.22.2-alpine3.23 AS build
WORKDIR /src
COPY package.json package-lock.json .npmrc tsconfig.base.json ./
COPY contracts/generated/ts/package.json contracts/generated/ts/
COPY services/mcp-tools/package.json services/mcp-tools/
# Only these two workspaces. allowScripts in package.json lets the Kafka client fetch its
# prebuilt librdkafka binding (musl build); every other install script stays disabled.
RUN npm ci --include-workspace-root -w @vigil/contracts -w @vigil/mcp-tools
COPY contracts/generated/ts/ contracts/generated/ts/
COPY services/mcp-tools/src/ services/mcp-tools/src/
COPY services/mcp-tools/tsconfig*.json services/mcp-tools/
RUN npm run build -w @vigil/contracts && npm run build -w @vigil/mcp-tools \
 && npm prune --omit=dev --include-workspace-root -w @vigil/contracts -w @vigil/mcp-tools \
 && find node_modules \( -name '*.map' -o -name '*.d.ts' -o -name '*.d.mts' -o -name '*.d.cts' \
      -o -name '*.md' -o -name '*.ts.map' \) -type f -delete \
 && rm -rf node_modules/@confluentinc/kafka-javascript/deps node_modules/@confluentinc/kafka-javascript/src

FROM node:24.22.2-alpine3.23
# The runtime needs node only: drop npm/corepack (size and attack surface).
RUN rm -rf /usr/local/lib/node_modules /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack
WORKDIR /app
ENV NODE_ENV=production \
    PORT=8003 \
    K6_BINARY=/usr/local/bin/k6 \
    K6_SCRIPTS_DIR=/app/k6
# k6 runs allow-listed scenarios for load.* tools (static Go binary).
COPY --from=grafana/k6:2.4.0 /usr/bin/k6 /usr/local/bin/k6
COPY --from=build /src/node_modules ./node_modules
COPY --from=build /src/contracts/generated/ts/package.json contracts/generated/ts/
COPY --from=build /src/contracts/generated/ts/dist contracts/generated/ts/dist
COPY --from=build /src/services/mcp-tools/package.json services/mcp-tools/
COPY --from=build /src/services/mcp-tools/dist services/mcp-tools/dist
COPY deploy/k6/*.js k6/
USER node
EXPOSE 8003
HEALTHCHECK --interval=10s --timeout=3s --retries=5 \
  CMD wget -qO- http://127.0.0.1:8003/health/ready >/dev/null || exit 1
CMD ["node", "services/mcp-tools/dist/main.js"]
