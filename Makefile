BINARY ?= wow-gate
BIN_DIR ?= $(HOME)/.local/bin
SKILL_DIR ?= $(HOME)/.agents/skills/wow-gate

.PHONY: all build check-no-http test install-skill install-skills install clean

all: build

build:
	CGO_ENABLED=0 go build -o $(BINARY) ./cmd/wow-gate
	$(MAKE) check-no-http

check-no-http:
	@deps=$$(go list -deps ./cmd/wow-gate) || exit 1; \
	if printf '%s\n' "$$deps" | grep -Ex 'net/http'; then \
		echo "error: net/http is linked in wow-gate" >&2; \
		exit 1; \
	fi

test:
	go test -race ./...
	$(MAKE) check-no-http

install-skill:
	mkdir -p $(SKILL_DIR)
	cp skills/wow-gate/SKILL.md $(SKILL_DIR)/SKILL.md

install-skills: install-skill
	@if [ -d "$(HOME)/.claude/skills" ]; then ln -sfn "$(SKILL_DIR)" "$(HOME)/.claude/skills/wow-gate"; fi
	@if [ -d "$(HOME)/.codex/skills" ]; then ln -sfn "$(SKILL_DIR)" "$(HOME)/.codex/skills/wow-gate"; fi

install: build
	install -d "$(BIN_DIR)"
	install -m 0755 "$(BINARY)" "$(BIN_DIR)/wow-gate"
	install -m 0755 scripts/wow-gate-wake-hook.sh "$(BIN_DIR)/wow-gate-wake-hook.sh"
	$(MAKE) install-skills

clean:
	rm -f $(BINARY)
