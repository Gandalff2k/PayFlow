# One Dockerfile for every service: docker build --build-arg SERVICE=payments -f deploy/docker/Dockerfile .
FROM golang:1.27.4 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
# Every binary in one step, the same for every image: BuildKit runs it once for all twelve.
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM gcr.io/distroless/static-debian13:nonroot
# Links the published package to the repository on GHCR.
LABEL org.opencontainers.image.source=https://github.com/Gandalff2k/PayFlow
ARG SERVICE
COPY --from=build /out/${SERVICE} /service
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/service"]
