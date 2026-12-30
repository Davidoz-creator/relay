# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS build
RUN apk add --no-cache gcc musl-dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 go build -trimpath -ldflags="-s -w" -o /out/relay ./cmd/relay \
 && CGO_ENABLED=1 go build -trimpath -ldflags="-s -w" -o /out/webhook-sink ./cmd/webhook-sink

FROM alpine:3.21
RUN apk add --no-cache ca-certificates libgcc \
 && adduser -D -H -u 10001 relay \
 && mkdir -p /data \
 && chown relay:relay /data
COPY --from=build /out/relay /usr/local/bin/relay
COPY --from=build /out/webhook-sink /usr/local/bin/webhook-sink
USER relay
VOLUME ["/data"]
EXPOSE 8080
ENTRYPOINT ["relay"]
CMD ["-addr", ":8080", "-db", "/data/relay.db"]
