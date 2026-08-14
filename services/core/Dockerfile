FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/relayops ./cmd/server && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/relay ./cmd/relay && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/execution-worker ./cmd/execution-worker && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/event-consumer ./cmd/event-consumer && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/alert-consumer ./cmd/alert-consumer

FROM alpine:3.21
RUN adduser -D -H -u 10001 relayops
WORKDIR /app
USER relayops
COPY --from=build /out/relayops /app/relayops
COPY --from=build /out/relay /app/relay
COPY --from=build /out/execution-worker /app/execution-worker
COPY --from=build /out/event-consumer /app/event-consumer
COPY --from=build /out/alert-consumer /app/alert-consumer
COPY --from=build /src/migrations /app/migrations
EXPOSE 8080
CMD ["/app/relayops"]
