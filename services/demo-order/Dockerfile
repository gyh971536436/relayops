FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/demo-order .

FROM alpine:3.21
RUN adduser -D -H -u 10001 app
USER app
COPY --from=build /out/demo-order /app/demo-order
EXPOSE 8090
ENTRYPOINT ["/app/demo-order"]
