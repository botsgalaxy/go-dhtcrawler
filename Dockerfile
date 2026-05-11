# syntax=docker/dockerfile:1

FROM golang:1.22-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" \
    -o /out/dhtcrawler ./cmd/dhtcrawler

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /data
COPY --from=build /out/dhtcrawler /usr/local/bin/dhtcrawler

# DHT (UDP) and HTTP UI
EXPOSE 6881/udp
EXPOSE 8000/tcp

VOLUME ["/data"]

ENTRYPOINT ["/usr/local/bin/dhtcrawler"]
CMD ["-db", "/data/dhtcrawler.db", "-http-addr", "0.0.0.0:8000"]
