# Multi-stage hardened container build for RelayGrid services.
FROM node:22-alpine AS web-build
RUN corepack enable && corepack prepare pnpm@12.26.0 --activate
WORKDIR /src/web
COPY web/package.json web/pnpm-lock.yaml* web/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile || pnpm install
COPY web/ ./
RUN pnpm build

FROM golang:1.26-alpine AS go-build
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
COPY --from=web-build /src/web/dist ./web/dist
ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/relay-api ./cmd/relay-api && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/relay-worker ./cmd/relay-worker && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/mock-sink ./cmd/mock-sink && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/relayctl ./cmd/relayctl && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/healthcheck ./cmd/healthcheck

FROM gcr.io/distroless/static-debian12:nonroot AS relay-api
COPY --from=go-build /out/relay-api /relay-api
COPY --from=go-build /out/healthcheck /healthcheck
USER nonroot:nonroot
EXPOSE 8080 9091
ENTRYPOINT ["/relay-api"]

FROM gcr.io/distroless/static-debian12:nonroot AS relay-worker
COPY --from=go-build /out/relay-worker /relay-worker
COPY --from=go-build /out/healthcheck /healthcheck
USER nonroot:nonroot
EXPOSE 9092
ENTRYPOINT ["/relay-worker"]

FROM gcr.io/distroless/static-debian12:nonroot AS mock-sink
COPY --from=go-build /out/mock-sink /mock-sink
COPY --from=go-build /out/healthcheck /healthcheck
USER nonroot:nonroot
EXPOSE 9090
ENTRYPOINT ["/mock-sink"]

FROM gcr.io/distroless/static-debian12:nonroot AS relayctl
COPY --from=go-build /out/relayctl /relayctl
USER nonroot:nonroot
ENTRYPOINT ["/relayctl"]
