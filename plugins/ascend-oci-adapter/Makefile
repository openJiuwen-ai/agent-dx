# Copyright (c) 2026 Ant Group Corporation.
# SPDX-License-Identifier: Apache-2.0

GO ?= go
GOOS ?= linux
GOARCH ?= amd64
ROOT := $(abspath ../..)
OUT ?= $(ROOT)/out/ascend-oci-adapter
OUTPUT ?= $(OUT)/bin/ascend-oci-adapter
VERSION ?= devel

.PHONY: build test fmt vet clean release

build:
	@mkdir -p "$(dir $(OUTPUT))"
	cd cmd/ascend-oci-adapter && \
		CGO_ENABLED=1 GOOS=$(GOOS) GOARCH=$(GOARCH) \
		$(GO) build -mod=readonly -trimpath -ldflags="-s -w -X main.adapterVersion=$(VERSION)" \
		-o "$(abspath $(OUTPUT))" .

test:
	cd cmd/ascend-oci-adapter && $(GO) test -mod=readonly ./...

fmt:
	@test -z "$$(cd cmd/ascend-oci-adapter && $(GO) fmt ./...)"

vet:
	cd cmd/ascend-oci-adapter && $(GO) vet -mod=readonly ./...

release:
	@test -n "$(VERSION)"
	GO="$(GO)" GOARCH="$(GOARCH)" DIST="$(OUT)/dist" ./scripts/build-release.sh "$(VERSION)"

clean:
	rm -rf "$(OUT)"
