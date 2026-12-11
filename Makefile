# avro-stream — build / test / cross-check / benchmark entry points.
#
#   make test        # all unit + integration tests (fast, debug)
#   make crosscheck  # build release, generate corpus, compare CLI vs Python oracle
#   make perf        # release SLO tests (ignored by default; timing-sensitive)
#   make bench       # print throughput/latency numbers from the CLI
#   make verify      # test + crosscheck

SHELL := /usr/bin/env bash
CARGO ?= cargo
CORPUS ?= /tmp/avro-corpus
CLI := target/release/avro-stream

.PHONY: help build release test test-release doc clippy fmt fmt-check corpus crosscheck bench perf verify clean

help:
	@echo "Targets:"
	@echo "  build       cargo build --all-targets (debug)"
	@echo "  release     cargo build --release"
	@echo "  test        cargo test (all non-ignored tests)"
	@echo "  test-release cargo test --release"
	@echo "  doc         cargo test --doc"
	@echo "  corpus      regenerate the Python verification corpus into $(CORPUS)"
	@echo "  crosscheck  release + corpus + 2.1M-check differential cross-check"
	@echo "  bench       run the CLI throughput/latency benchmarks"
	@echo "  perf        run the ignored release SLO tests (asserts thresholds)"
	@echo "  verify      test + crosscheck"
	@echo "  clippy      cargo clippy --all-targets (if installed)"
	@echo "  fmt         cargo fmt"
	@echo "  clean       cargo clean"

build:
	$(CARGO) build --all-targets

release:
	$(CARGO) build --release

test:
	$(CARGO) test

test-release:
	$(CARGO) test --release

doc:
	$(CARGO) test --doc

clippy:
	@if command -v cargo-clippy >/dev/null 2>&1; then \
		$(CARGO) clippy --all-targets -- -D warnings; \
	else echo "clippy not installed; skipping"; fi

fmt:
	$(CARGO) fmt --all

fmt-check:
	$(CARGO) fmt --all -- --check

corpus:
	python3 -I tools/make_corpus.py $(CORPUS)

crosscheck: release corpus
	python3 -I tools/crosscheck.py $(CORPUS) $(CLI)

bench: release
	@echo "== null numbers (>=350 MB/s target) =="
	./$(CLI) bench null-numbers --mb 128
	@echo "== deflate output (>=150 MB/s target) =="
	./$(CLI) bench deflate --mb 128
	@echo "== 768-float vectors (>=1 GB/s target) =="
	./$(CLI) bench vectors --mb 128
	@echo "== null per-record latency (mean<=8us p99<=40us) =="
	./$(CLI) bench latency-null
	@echo "== deflate first 64 KiB latency (<=2ms) =="
	./$(CLI) bench latency-deflate

perf: release
	$(CARGO) test --release --test perf -- --ignored --nocapture

verify: test crosscheck doc
	@echo "verify OK"

clean:
	$(CARGO) clean
	rm -rf $(CORPUS)
