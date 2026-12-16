FROM node:26.15.0-slim@sha256:d1bc497dd8ceb2b022365a924f667bca16d1cfe64079911ede70f426a8346818 AS deps
WORKDIR /app
COPY api/package.json api/package-lock.json api/.npmrc ./
# typescript comes in as an optional peer of cosmiconfig (mjml): not needed at runtime
RUN npm ci --omit=dev --ignore-scripts \
  && rm -rf node_modules/typescript node_modules/@typescript \
  && find node_modules -type f \( -name '*.map' -o -name '*.d.ts' -o -name '*.d.mts' -o -name '*.d.cts' -o -name '*.md' \) -delete

FROM node:26.15.0-slim@sha256:d1bc497dd8ceb2b022365a924f667bca16d1cfe64079911ede70f426a8346818 AS runtime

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
