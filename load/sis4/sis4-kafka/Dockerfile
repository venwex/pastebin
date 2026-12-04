FROM golang:1.26 AS build
WORKDIR /src
COPY . .
RUN go mod edit -require=github.com/segmentio/kafka-go@v0.4.49 && go mod download
RUN go test -mod=mod ./internal/analytics
RUN CGO_ENABLED=0 GOOS=linux go build -mod=mod -buildvcs=false -o /out/pastebin ./cmd/api
RUN CGO_ENABLED=0 GOOS=linux go build -mod=mod -buildvcs=false -o /out/views-worker ./cmd/views-worker
RUN CGO_ENABLED=0 GOOS=linux go build -mod=mod -o /out/goose github.com/pressly/goose/v3/cmd/goose
RUN cp go.mod go.sum /out/
FROM alpine:3.22
WORKDIR /app
COPY --from=build /out/ /app/
COPY internal/migrations /migrations
EXPOSE 8080 8081
ENTRYPOINT ["/app/pastebin"]
