.PHONY: build test clippy fmt test-linux fuzz

IMAGE := railgun-test-linux
DOCKER_RUN := docker run --rm -v $(CURDIR):/src -v railgun-cargo:/usr/local/cargo/registry -v railgun-target:/target $(IMAGE)

build:
	cargo build --release --workspace

test:
	cargo test --workspace

clippy:
	cargo clippy --workspace --all-targets -- -D warnings

fmt:
	cargo fmt --all

# Runs the suite on Linux twice: once with io_uring available (seccomp
# unconfined) and once under Docker's default seccomp profile, which blocks
# io_uring and so exercises the epoll fallback.
test-linux:
	@docker info >/dev/null 2>&1 || { echo "docker daemon not responding (start colima)"; exit 1; }
	docker build -q -t $(IMAGE) -f docker/test-linux.Dockerfile docker >/dev/null
	docker run --rm --security-opt seccomp=unconfined -v $(CURDIR):/src -v railgun-cargo:/usr/local/cargo/registry -v railgun-target:/target $(IMAGE) cargo test --workspace
	$(DOCKER_RUN) cargo test --workspace

fuzz:
	cd fuzz && cargo +nightly fuzz run request -- -max_total_time=300
