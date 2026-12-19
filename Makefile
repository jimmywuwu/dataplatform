.PHONY: fmt vet test build docker
fmt:
	gofmt -l -w .
vet:
	go vet ./...
test:
	go test -race ./...
build:
	go build -o bin/api ./cmd/api
docker:
	docker build -t dataplatform-api:dev .
