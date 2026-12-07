FROM golang:1.26.3-alpine3.22 AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG COMMAND_PACKAGE=./cmd/app
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /service "${COMMAND_PACKAGE}"

FROM alpine:3.22
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=build /service /usr/local/bin/service
ENTRYPOINT ["/usr/local/bin/service"]
