MODULE ?= order-log
PROFILE ?= quick

.PHONY: bench verify test help

help:
	@echo "make bench  MODULE=order-log PROFILE=quick|full   measure both designs on this machine"
	@echo "make verify MODULE=order-log                      run the tests and a short checked benchmark"
	@echo "modules: order-log, order-pipeline (needs PostgreSQL, see modules/order-pipeline/README.md)"

bench:
	cd modules/$(MODULE) && go run ./cmd/bench -profile $(PROFILE)

verify:
	cd modules/$(MODULE) && go vet ./... && go test -race -count=1 ./... && go run ./cmd/bench -profile verify

test:
	cd modules/$(MODULE) && go test -count=1 ./...
