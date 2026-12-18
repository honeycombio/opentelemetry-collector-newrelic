COMPONENT_DIRS := newrelicreceiver
BUILDER_VERSION := v0.167.0
MDATAGEN := $(CURDIR)/bin/mdatagen

.PHONY: builder
builder:
	go install go.opentelemetry.io/collector/cmd/builder@$(BUILDER_VERSION)

.PHONY: build
build: builder
	GOWORK=off builder --config builder-config.yaml

.PHONY: run
run: build
	./otelcol-dev/otelcol-dev --config config.yaml

.PHONY: test
test:
	@for dir in $(COMPONENT_DIRS); do (cd $$dir && go test -race ./...) || exit 1; done

.PHONY: fmt
fmt:
	gofmt -w $(COMPONENT_DIRS)

.PHONY: generate
generate: $(MDATAGEN)
	@for dir in $(COMPONENT_DIRS); do (cd $$dir && $(MDATAGEN) metadata.yaml) || exit 1; done

# mdatagen's module has replace directives, so it cannot be installed with "go install pkg@version".
$(MDATAGEN):
	@tmpdir=$$(mktemp -d); \
	git -c advice.detachedHead=false clone --quiet --depth=1 --branch $(BUILDER_VERSION) https://github.com/open-telemetry/opentelemetry-collector.git "$$tmpdir/otelcol" || exit 1; \
	(cd "$$tmpdir/otelcol/cmd/mdatagen" && GOBIN=$(CURDIR)/bin go install .) || exit 1; \
	rm -rf "$$tmpdir"

.PHONY: clean
clean:
	rm -rf otelcol-dev bin
