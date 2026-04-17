# syntax=docker/dockerfile:1.7

# ---- build stage ----
FROM golang:1.22-alpine AS build
WORKDIR /src

# Cache go.mod/go.sum layer so code-only changes don't redownload deps.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Static binary: no cgo, stripped symbols, reproducible builds.
RUN CGO_ENABLED=0 GOOS=linux GOARCH=$(go env GOARCH) \
    go build -trimpath -ldflags="-s -w" -o /out/portfolio-rebalancer ./cmd/api

# ---- runtime stage ----
# distroless static = ~2MB base, no shell, no package manager, nonroot by default.
FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /

COPY --from=build /out/portfolio-rebalancer /portfolio-rebalancer

EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/portfolio-rebalancer"]
