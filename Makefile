# Build targets. The default builds the gateway and provider proxy; the
# standalone Command Code proxy, provider proxy and opencode-serve are the same
# package compiled with the commandcode_proxy / airouter_proxy /
# opencode_serve tags, which swap main.go for their own entry point and leave
# the gateway out. opencode-serve is built on demand, not by `make all`.

GO           ?= go
BIN          ?= airouter
CC_BIN       ?= commandcode-proxy
AIROUTER_PROXY_BIN ?= airouter-proxy
OPENCODE_SERVE_BIN ?= opencode-serve
GOFLAGS      ?=

.PHONY: all build commandcode-proxy airouter-proxy opencode-serve test vet clean

all: build airouter-proxy

build:
	$(GO) build $(GOFLAGS) -o $(BIN) .

commandcode-proxy:
	$(GO) build $(GOFLAGS) -tags commandcode_proxy -o $(CC_BIN) .

airouter-proxy:
	$(GO) build $(GOFLAGS) -tags airouter_proxy -o $(AIROUTER_PROXY_BIN) .

opencode-serve:
	$(GO) build $(GOFLAGS) -tags opencode_serve -o $(OPENCODE_SERVE_BIN) .

test:
	$(GO) test $(GOFLAGS) -count=1 ./...

vet:
	$(GO) vet $(GOFLAGS) ./...

clean:
	rm -f $(BIN) $(CC_BIN) $(AIROUTER_PROXY_BIN) $(OPENCODE_SERVE_BIN)
