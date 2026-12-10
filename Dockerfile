# One image for every process: API (+ dashboard), worker, reaper,
# scheduler, migrations, key CLI. The compose file picks the command.
#
#   docker build -t task-queue .
#   docker run --rm -e DATABASE_URL=... task-queue node dist/migrate.js
#   docker run --rm -e DATABASE_URL=... -p 8080:3001 task-queue            (API + dashboard)
#   docker run --rm -e DATABASE_URL=... task-queue node dist/worker.js

# ---- build: compile the backend and the dashboard ----
FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json tsconfig.json ./
RUN npm ci --no-audit --no-fund
COPY src ./src
RUN npx tsc

COPY frontend/package.json frontend/package-lock.json ./frontend/
RUN cd frontend && npm ci --no-audit --no-fund
COPY frontend ./frontend
# Empty = the dashboard calls the API on its own origin (the API serves it).
ARG VITE_API_URL=""
RUN cd frontend && VITE_API_URL="$VITE_API_URL" npm run build

# ---- production dependencies only ----
FROM node:22-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund

# ---- runtime ----
FROM node:22-alpine
ENV NODE_ENV=production \
    DASHBOARD_DIR=/app/frontend/dist \
    CORS_ORIGIN=""
WORKDIR /app
COPY package.json ./
COPY --from=deps /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY --from=build /app/frontend/dist ./frontend/dist
# Read at run time, relative to dist/: SQL migrations, and the only
# scripts and saved queries job types may name (invariant 8). Adding one
# is a code change and an image rebuild, on purpose.
COPY migrations ./migrations
COPY scripts ./scripts
COPY queries ./queries
# Not root: a script job runs as this user too.
USER node
EXPOSE 3001
CMD ["node", "dist/api/server.js"]
