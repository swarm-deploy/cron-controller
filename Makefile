.PHONY: gen test lint check e2e

gen:
	PATH="/home/artem/go/bin:$$PATH" protoc -I api/proto --go_out=pkg/grpc-api --go_opt=paths=source_relative --go-grpc_out=pkg/grpc-api --go-grpc_opt=paths=source_relative api/proto/croncontroller/v1/cron_controller.proto
	go generate ./...

test:
	go test -race ./...

lint:
	golangci-lint run

check: lint test

e2e:
	go test -race -count=1 -tags=e2e -run '^TestControllerRestartE2E$$' ./internal/engine
	go test -race -count=1 ./e2e/...
