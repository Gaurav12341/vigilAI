# syntax=docker/dockerfile:1
# Build context: repository root.  docker build -f services/console/Dockerfile .
FROM node:24.22.2-alpine3.23 AS build
WORKDIR /src
ENV NEXT_TELEMETRY_DISABLED=1
COPY package.json package-lock.json .npmrc tsconfig.base.json ./
COPY contracts/generated/ts/package.json contracts/generated/ts/
COPY services/console/package.json services/console/
# allowScripts (root package.json) lets only the Kafka client fetch its prebuilt musl binding.
RUN npm ci --include-workspace-root -w @vigil/contracts -w @vigil/console
COPY contracts/generated/ts/ contracts/generated/ts/
COPY services/console/ services/console/
RUN rm -rf services/console/.next services/console/node_modules/.cache \
 && npm run build -w @vigil/contracts && npm run build -w @vigil/console \
 && rm -rf node_modules/@confluentinc/kafka-javascript/deps node_modules/@confluentinc/kafka-javascript/src

FROM node:24.22.2-alpine3.23
RUN rm -rf /usr/local/lib/node_modules /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack
WORKDIR /app
ENV NODE_ENV=production NEXT_TELEMETRY_DISABLED=1 PORT=3001 HOSTNAME=0.0.0.0
# Standalone server (traced dependencies only) + static assets.
COPY --from=build /src/services/console/.next/standalone ./
COPY --from=build /src/services/console/.next/static services/console/.next/static
# Native Kafka client: copy the whole package (the tracer can miss its .node binding).
COPY --from=build /src/node_modules/@confluentinc/kafka-javascript node_modules/@confluentinc/kafka-javascript
COPY --from=build /src/node_modules/bindings node_modules/bindings
COPY --from=build /src/node_modules/file-uri-to-path node_modules/file-uri-to-path
USER node
EXPOSE 3001
HEALTHCHECK --interval=10s --timeout=3s --retries=5 \
  CMD wget -qO- http://127.0.0.1:3001/health/ready >/dev/null || exit 1
CMD ["node", "services/console/server.js"]
