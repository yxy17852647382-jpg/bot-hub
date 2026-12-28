BINARY := bot-hub
BUILD_DIR := bin
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo "v0.2.16")
LDFLAGS := -s -w -X main.Version=$(VERSION)

.PHONY: build install test clean lint

build:
	@mkdir -p $(BUILD_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BUILD_DIR)/$(BINARY) ./cmd/bot-hub

install: build
	@mkdir -p $(HOME)/.local/bin
	cp $(BUILD_DIR)/$(BINARY) $(HOME)/.local/bin/$(BINARY).tmp
	chmod +x $(HOME)/.local/bin/$(BINARY).tmp
	mv -f $(HOME)/.local/bin/$(BINARY).tmp $(HOME)/.local/bin/$(BINARY)
	@echo "Installed to $(HOME)/.local/bin/$(BINARY)"

test:
	go test -v ./...

clean:
	rm -rf $(BUILD_DIR)
