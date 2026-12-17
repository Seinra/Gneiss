BRANCH=`git rev-parse --abbrev-ref HEAD`
COMMIT=`git rev-parse --short HEAD`
GOLDFLAGS="-X github.com/Seinra/gneiss/v2/version.Branch=$(BRANCH) -X github.com/Seinra/gneiss/v2/version.Commit=$(COMMIT)"
GOFILES=$(shell find . -name \*.go)
REPOSITORY_ROOT := $(shell git rev-parse --show-toplevel)
GOTOOLCHAIN ?= go$(shell cat $(REPOSITORY_ROOT)/.go-version)

TESTFLAGS_RACE=-race=false
ifdef ENABLE_RACE
	TESTFLAGS_RACE=-race=true
endif

TESTFLAGS_CPU=
ifdef CPU
	TESTFLAGS_CPU=-cpu=$(CPU)
endif
TESTFLAGS=$(TESTFLAGS_RACE) $(TESTFLAGS_CPU) $(EXTRA_TESTFLAGS)

TESTFLAGS_TIMEOUT=30m
ifdef TIMEOUT
	TESTFLAGS_TIMEOUT=$(TIMEOUT)
endif

TESTFLAGS_ENABLE_STRICT_MODE=false
ifdef ENABLE_STRICT_MODE
	TESTFLAGS_ENABLE_STRICT_MODE=$(ENABLE_STRICT_MODE)
endif

.EXPORT_ALL_VARIABLES:
TEST_ENABLE_STRICT_MODE=${TESTFLAGS_ENABLE_STRICT_MODE}

.PHONY: fmt
fmt:
	@echo "Verifying gofmt, failures can be fixed with ./scripts/fix.sh"
	@!(gofmt -l -s -d ${GOFILES} | grep '[a-z]')

	@echo "Verifying goimports, failures can be fixed with ./scripts/fix.sh"
	@!(go tool golang.org/x/tools/cmd/goimports -l -d ${GOFILES} | grep '[a-z]')

.PHONY: lint
lint:
	golangci-lint run ./...

.PHONY: test
test:
	BBOLT_VERIFY=all go test -v ${TESTFLAGS} -timeout ${TESTFLAGS_TIMEOUT}
	BBOLT_VERIFY=all go test -v ${TESTFLAGS} ./internal/...
	BBOLT_VERIFY=all go test -v ${TESTFLAGS} ./cmd/gneiss/...

.PHONY: coverage
coverage:
	go test -v -timeout ${TESTFLAGS_TIMEOUT} \
		-coverprofile cover.out -covermode atomic

.PHONY: docs-links
	docs-links:
	python3 scripts/check-doc-links.py

.PHONY: quickstart-check
quickstart-check:
	python3 scripts/check-quickstart.py

BOLT_CMD=gneiss

build:
	go build -ldflags ${GOLDFLAGS} -o bin/${BOLT_CMD} ./cmd/${BOLT_CMD}

.PHONY: clean
clean: # Clean binaries
	rm -f ./bin/${BOLT_CMD}

.PHONY: gofail-enable
gofail-enable:
	go tool go.etcd.io/gofail enable .

.PHONY: gofail-disable
gofail-disable:
	go tool go.etcd.io/gofail disable .

.PHONY: test-failpoint
test-failpoint:
	@echo "[failpoint] freelist test"
	BBOLT_VERIFY=all go test -v ${TESTFLAGS} -timeout 30m ./tests/failpoint

.PHONY: test-race
# Full suite with the race detector explicitly enabled (opt-in upstream,
# here as a one-word target).
test-race:
	ENABLE_RACE=1 $(MAKE) test

.PHONY: test-retry
# Re-runs the full suite twice: a green run under -count=2 also exercises
# cold-test-cache behavior and once-flaky ordering.
test-retry:
	EXTRA_TESTFLAGS=-count=2 $(MAKE) test

.PHONY: test-robustness # Running robustness tests requires root permission for now
# TODO: Remove sudo once we fully migrate to the prow infrastructure
test-robustness: gofail-enable build
	sudo env PATH=$$PATH go test -v ${TESTFLAGS} ./tests/dmflakey -test.root
	sudo env PATH=$(PWD)/bin:$$PATH go test -v ${TESTFLAGS} ${ROBUSTNESS_TESTFLAGS} ./tests/robustness -test.root

.PHONY: test-benchmark-compare
# Runs benchmark tests on the current git ref and the given REF, and compares
# the two.
test-benchmark-compare:
	@git fetch
	./scripts/compare_benchmarks.sh $(REF)
