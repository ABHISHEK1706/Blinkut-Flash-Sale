FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY src/*.go src/schema.sql ./src/
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /blinkut ./src

FROM alpine:3.22
RUN addgroup -S -g 10001 blinkut && adduser -S -D -H -u 10001 -G blinkut blinkut \
    && mkdir -p /var/log/blinkut && chown blinkut:blinkut /var/log/blinkut
COPY --from=build /blinkut /usr/local/bin/blinkut
USER blinkut
ENTRYPOINT ["blinkut"]
