FROM golang:1.27.5 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY pkg/grpc-api/go.mod pkg/grpc-api/go.sum ./pkg/grpc-api/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/cron-controller ./cmd/cron-controller

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/cron-controller /cron-controller
EXPOSE 8081
ENTRYPOINT ["/cron-controller"]
CMD ["-config", "/etc/cron-controller/config.yaml"]
