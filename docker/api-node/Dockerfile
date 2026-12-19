FROM node:26.15.1-slim@sha256:93330489917cc57bb5e8a42bed374e39b892d93bb7b8389b61e2a139f434016c AS deps
WORKDIR /app
COPY api/package.json api/package-lock.json api/.npmrc ./
RUN npm ci --omit=dev --ignore-scripts \
  && find node_modules -type f \( -name '*.map' -o -name '*.d.ts' -o -name '*.d.mts' -o -name '*.d.cts' -o -name '*.md' \) -delete

FROM node:26.15.1-slim@sha256:93330489917cc57bb5e8a42bed374e39b892d93bb7b8389b61e2a139f434016c AS runtime

# tini: PID 1 reaps orphans and forwards SIGTERM to node
RUN apt-get update \
  && apt-get install -y --no-install-recommends just tini \
  && rm -rf /var/lib/apt/lists/* \
  && rm -rf /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/corepack \
    /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack

ENV NODE_ENV=production \
  TZ=UTC \
  NODE_COMPILE_CACHE=/tmp/node-compile-cache

WORKDIR /app
COPY --from=deps /app/node_modules ./node_modules
COPY api/package.json api/justfile ./
COPY api/src ./src

USER 1000:1000

ENTRYPOINT ["/usr/bin/tini", "--"]
# just does not forward SIGTERM to its child: serve through sh exec, not `just serve-node`
CMD ["sh", "-c", "exec node --max-old-space-size-percentage=70 --disable-proto=throw src/main.ts http \"${PORT:?}\""]
