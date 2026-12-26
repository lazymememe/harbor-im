.PHONY: fmt fmt-check lint tools test-tools vet test integration distributed proto up down demo load build openapi assistant assistant-test

GOIMPORTS ?= goimports
STATICCHECK ?= staticcheck
SHFMT ?= shfmt
RUFF ?= ruff
SHELLCHECK ?= shellcheck
PRETTIER ?= ./node_modules/.bin/prettier
PYTHON ?= python3
export GOIMPORTS SHFMT RUFF PRETTIER PYTHON

fmt:
	./scripts/check-style.sh --write
fmt-check:
	./scripts/check-style.sh --check
lint: fmt-check vet
	$(STATICCHECK) ./internal/... ./cmd/... ./migrations/... ./api/...
	$(RUFF) check assistant scripts
	$(SHELLCHECK) -x scripts/*.sh
tools:
	go install golang.org/x/tools/cmd/goimports@v0.53.0
	go install honnef.co/go/tools/cmd/staticcheck@v0.8.2
	go install mvdan.cc/sh/v3/cmd/shfmt@v3.14.1
test-tools:
	node --test scripts/tests/chat-history.test.cjs
	$(PYTHON) -m unittest discover -s scripts/tests
vet:
	go vet ./...
test:
	go test -race ./...
integration:
	./scripts/test-integration.sh
distributed:
	./scripts/test-distributed.sh
proto:
	./scripts/generate-rpc.sh
up:
	./scripts/init-env.sh
	./scripts/init-certs.sh
	docker compose up -d --build

down:
	docker compose down
build:
	mkdir -p bin
	CGO_ENABLED=0 go build -buildvcs=false -trimpath -o bin/harbor ./cmd/harbor
demo:
	go run ./cmd/demo
load:
	go run ./cmd/load -n 300 -c 8
openapi:
	$(PYTHON) scripts/generate-openapi.py

assistant:
	$(PYTHON) -m uvicorn assistant.app:app --host 127.0.0.1 --port 8092 --no-access-log
assistant-test:
	$(PYTHON) -m pytest -q assistant/tests

.PHONY: check-generated check-migrations recovery ci-dependencies
check-generated:
	@set -eu; tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	./scripts/generate-rpc.sh "$$tmp"; \
	$(PYTHON) scripts/generate-openapi.py "$$tmp/api/openapi.json"; \
	for f in api/rpc/business.pb.go api/rpc/business_grpc.pb.go api/openapi.json; do cmp "$$f" "$$tmp/$$f"; done
check-migrations:
	go test -count=1 ./migrations
	cd migrations && sha256sum --check SHA256SUMS
	@cd migrations && sha256sum *.sql | cmp - SHA256SUMS
recovery:
	$(PYTHON) scripts/isolated-check.py recovery
ci-dependencies:
	$(PYTHON) scripts/isolated-check.py integration
