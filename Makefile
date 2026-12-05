# Build targets. The default builds all binaries; the standalone Command Code
# proxy and provider proxy are the same package compiled with the
# commandcode_proxy / airouter_proxy tags, which swap main.go for their own
# entry point and leave the gateway out.

GO           ?= go
BIN          ?= airouter
CC_BIN       ?= commandcode-proxy
AIROUTER_PROXY_BIN ?= airouter-proxy
OPENCODE_SERVE_BIN ?= opencode-serve
GOFLAGS      ?=

.PHONY: all build commandcode-proxy airouter-proxy opencode-serve test vet clean

all: build airouter-proxy opencode-serve

build:
	$(GO) build $(GOFLAGS) -o $(BIN) .

commandcode-proxy:
	$(GO) build $(GOFLAGS) -tags commandcode_proxy -o $(CC_BIN) .

airrouter-proxy:
	$(GO) build $(GOFLAGS) -tags airouter_proxy -o $(AIROUTER_PROXY_BIN) .

opencode-serve:
	$(GO) build $(GOFLAGS) -tags opencode_serve -o $(OPENCODE_SERVE_BIN) .

test:
	$(GO) test $(GOFLAGS) -count=1 ./...

vet:
	$(GO) vet $(GOFLAGS) ./...

clean:
	rm -f $(BIN) $(CC_BIN) $(AIROUTER_PROXY_BIN) $(OPENCODE_SERVE_BIN)
