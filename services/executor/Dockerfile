FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -o /out/executor .

FROM alpine:3.21
RUN adduser -D -u 10001 relayops
USER relayops
COPY --from=build /out/executor /app/executor
ENTRYPOINT ["/app/executor"]
