FROM node:22-alpine

WORKDIR /app

COPY package.json package-lock.json ./
COPY packages/shared/package.json packages/shared/
COPY services/payments/package.json services/payments/
COPY services/allocation/package.json services/allocation/
COPY services/results/package.json services/results/
COPY workers/admit-card/package.json workers/admit-card/
COPY workers/scan-ingest/package.json workers/scan-ingest/
COPY workers/scoring/package.json workers/scoring/
COPY workers/notifications/package.json workers/notifications/
COPY simulators/payment-gateway/package.json simulators/payment-gateway/
COPY simulators/scanning-hub/package.json simulators/scanning-hub/
COPY simulators/notification-vendors/package.json simulators/notification-vendors/
COPY simulators/department-webhook/package.json simulators/department-webhook/
COPY apps/web/package.json apps/web/

RUN npm ci

COPY packages ./packages
COPY services ./services
COPY workers ./workers
COPY simulators ./simulators
COPY apps ./apps
