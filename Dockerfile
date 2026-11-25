FROM golang:1.23.6-bookworm AS source
ARG GOPROXY=https://proxy.golang.org
ENV GOPROXY=${GOPROXY}
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
FROM source AS check
RUN go test -mod=mod ./...
FROM check AS build
RUN CGO_ENABLED=0 go build -mod=mod -trimpath -o /out/epochvalve ./cmd/epochvalve
FROM debian:bookworm-slim
COPY --from=build /out/epochvalve /usr/local/bin/epochvalve
USER 65534:65534
ENTRYPOINT ["/usr/local/bin/epochvalve"]
