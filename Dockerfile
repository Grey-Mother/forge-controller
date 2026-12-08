# ---------- Builder ----------
FROM node:26-slim AS builder
WORKDIR /app

# Install deps using lockfile only (pnpm via corepack, which Node 25+ no longer bundles; build scripts gated by pnpm-workspace.yaml)
RUN npm install -g corepack && corepack enable
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile

# Copy source and build
COPY . .

RUN pnpm run build

# Prune dev deps to get a prod node_modules snapshot we can copy
RUN pnpm prune --prod

# ---------- Runtime ----------
FROM node:26-slim AS runtime
WORKDIR /app

ENV NODE_ENV=production
# Copy only production deps and build output from builder
COPY --from=builder --chown=node:node /app/node_modules ./node_modules
COPY --from=builder --chown=node:node /app/dist ./dist
COPY --from=builder --chown=node:node /app/package*.json ./
COPY --from=builder --chown=node:node /app/src/docs/swagger.yaml ./dist/docs/swagger.yaml

# Switch to the non-root user that ships with the official node image
USER node

ENTRYPOINT ["node", "dist/index.js"]
