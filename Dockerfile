FROM golang:1.25-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /out/api ./cmd/api \
    && CGO_ENABLED=0 go build -trimpath -o /out/consumer ./cmd/consumer

FROM alpine:3.22
WORKDIR /app
COPY --from=build /out/api /app/api
COPY --from=build /out/consumer /app/consumer
USER 65532:65532
CMD ["/app/api"]
