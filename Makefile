.PHONY: fmt vet test build docker python-runtime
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
python-runtime:
	docker build -t dataplatform/python-runtime:3.12-2 deploy/python-runtime
	kind load docker-image dataplatform/python-runtime:3.12-2 --name dataplatform
