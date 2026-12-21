.PHONY: generate build run migrate migrate-status migrate-down test test-integration lint

PUSH_PROTO_GO_PACKAGE := github.com/VladimirovArtem/template/internal/generated/push/v1

generate:
	mkdir -p api internal/generated
	go tool oapi-codegen -config config/oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	@set -e; plugins=$$(mktemp -d); trap 'rm -rf "$$plugins"' EXIT; \
		go build -o "$$plugins/" google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc; \
		protoc --plugin=protoc-gen-go="$$plugins/protoc-gen-go" \
			--plugin=protoc-gen-go-grpc="$$plugins/protoc-gen-go-grpc" \
			--go_out=internal/generated --go_opt=paths=source_relative \
			--go_opt=Mpush/v1/push.proto=$(PUSH_PROTO_GO_PACKAGE) \
			--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
			--go-grpc_opt=Mpush/v1/push.proto=$(PUSH_PROTO_GO_PACKAGE) \
			-I contracts/proto contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto
	go generate ./internal/gateway/... ./internal/usecase/... ./internal/http/... ./internal/grpc/... ./internal/infra/telemetry/... ./internal/infra/kafka/... ./internal/consumer/... ./internal/worker/... ./internal/container/... ./internal/positionstream/...

build:
	mkdir -p bin
	go build -o bin/trip-service ./cmd/trip-service

run: build
	./bin/trip-service -local-env

migrate:
	go run ./scripts/migrate up

migrate-status:
	go run ./scripts/migrate status

migrate-down:
	go run ./scripts/migrate down

test:
	mkdir -p bin
	go test -race -count=2 -coverprofile=bin/coverage.out -coverpkg=./internal/domain/...,./internal/usecase/... ./...
	go tool cover -func=bin/coverage.out

test-integration:
	go test -tags=integration -race -count=2 -timeout=6m -v ./internal/repository/trip

lint:
	golangci-lint run ./...
	golangci-lint run --build-tags=integration ./...
