FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/collector ./cmd/collector
RUN CGO_ENABLED=0 go build -o /out/loadgen ./cmd/loadgen

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=builder /out/collector /usr/local/bin/collector
COPY --from=builder /out/loadgen /usr/local/bin/loadgen
VOLUME ["/data"]
EXPOSE 4317 4318 8080
ENTRYPOINT ["/usr/local/bin/collector"]
