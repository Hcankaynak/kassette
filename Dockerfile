# syntax=docker/dockerfile:1
# Kassette: multi-stage build. Node builds the frontend, Go embeds it into one
# static binary, the final image is distroless, non-root, listening on 8080.

# The web and build stages run on the build machine's platform and
# cross-compile, so multi-arch builds need no emulation for npm or go.

# ---- frontend ----
FROM --platform=$BUILDPLATFORM node:22-alpine AS web
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
# Vite writes to ../internal/web/dist (the Go embed directory).
RUN mkdir -p ../internal/web/dist && npm run build

# ---- backend ----
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
COPY --from=web /src/internal/web/dist/ internal/web/dist/
ARG VERSION=dev
ARG TARGETOS=linux
ARG TARGETARCH
RUN GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/kassette ./cmd/kassette \
 && GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w" -o /out/datagen ./cmd/datagen
# Data directory owned by the distroless nonroot user (65532), so a fresh
# named volume mounted at /data inherits the right ownership.
RUN mkdir -p /out/data && chown 65532:65532 /out/data

# ---- sample data generator (dev only: `docker build --target datagen`) ----
FROM gcr.io/distroless/static-debian12:nonroot AS datagen
COPY --from=build /out/datagen /usr/local/bin/datagen
ENTRYPOINT ["datagen"]

# ---- runtime (default target) ----
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/kassette /usr/local/bin/kassette
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
ENV KASSETTE_DATA_DIR=/data KASSETTE_LISTEN=:8080 KASSETTE_LOG_FORMAT=json
EXPOSE 8080
VOLUME ["/data"]
HEALTHCHECK --interval=10s --timeout=5s --start-period=5s --retries=3 CMD ["kassette", "healthcheck"]
ENTRYPOINT ["kassette"]
CMD ["serve"]
