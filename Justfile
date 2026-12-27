set shell := ["bash", "-euo", "pipefail", "-c"]

cargo_audit_tool := "cargo:cargo-audit@0.22.2"
cargo_cyclonedx_tool := "cargo:cargo-cyclonedx@0.5.9"
cargo_deny_tool := "cargo:cargo-deny@0.20.2"
cargo_llvm_cov_tool := "cargo:cargo-llvm-cov@0.9.0"
cargo_machete_tool := "cargo:cargo-machete@0.10.1"

default:
    @just --list

bootstrap:
    mise install --jobs 1
    mise install --jobs 1 {{cargo_audit_tool}} {{cargo_cyclonedx_tool}} {{cargo_deny_tool}} {{cargo_llvm_cov_tool}} {{cargo_machete_tool}}
    # .mise.toml [env] sets RUSTC_WRAPPER=sccache, so the pinned sccache must be on PATH.
    sccache --version

setup: bootstrap
    just hygiene --fetch
    cargo fetch --locked

check: bootstrap format-check lint test unused-deps contract-check repository-check repository-tests build-check license-check secret-scan bump-preview (hygiene "--base" "origin/main")

format:
    cargo fmt --all

format-check:
    cargo fmt --all -- --check

lint:
    cargo clippy --all-targets --all-features --locked -- -D warnings

test:
    cargo test --all-features --locked

source-characterization:
    cargo test --all-features --locked --test extractor_di_test discogs
    cargo test --all-features --locked discogs::parser::tests::
    cargo test --all-features --locked discogs::normalize::tests::
    cargo test --all-features --locked discogs::rules::tests::

# Real-broker tests (#[ignore]d in `just test`): start a disposable RabbitMQ at the deployment
# pin, run them, and always remove the container and its anonymous volumes. Needs docker.
rabbitmq_image := "rabbitmq@sha256:c200fd496482cda18c412be4e6f244830e1e75949b8cf5f0e887cea9ea456109"

test-integration:
    #!/usr/bin/env bash
    set -euo pipefail
    name="gm-ingest-it-$$"
    trap 'docker rm -f -v "$name" >/dev/null 2>&1 || true' EXIT
    docker run -d --name "$name" --user rabbitmq -p 127.0.0.1::5672 {{rabbitmq_image}} >/dev/null
    port="$(docker port "$name" 5672/tcp | head -n1 | sed 's/.*://')"
    for _ in $(seq 1 60); do
        docker exec "$name" rabbitmq-diagnostics -q ping >/dev/null 2>&1 && break
        sleep 2
    done
    docker exec "$name" rabbitmq-diagnostics -q ping >/dev/null
    export GM_TEST_AMQP_URL="amqp://guest:guest@127.0.0.1:${port}" GM_TEST_RABBITMQ_CONTAINER="$name"
    # macOS has no `timeout`; Homebrew coreutils calls it `gtimeout`. Without either, run unbounded.
    if command -v timeout >/dev/null 2>&1; then limit=(timeout 600)
    elif command -v gtimeout >/dev/null 2>&1; then limit=(gtimeout 600)
    else limit=(); echo "warning: neither timeout nor gtimeout found, running without a time limit" >&2; fi
    ${limit[@]+"${limit[@]}"} cargo test --all-features --locked --lib -- --ignored --test-threads=1

# Quick-start smoke: start a disposable RabbitMQ at the deployment pin, create the `groovemap`
# user the service logs in as, declare the four exchanges and bind one queue to each (an
# unroutable publish fails the run closed, so a type with no queue cannot be smoked), run the four
# synthetic manifests as one dump, then print the events each queue received and check them
# against the fixture. Always removes the container, its volumes and the scratch data directory.
# Needs docker. FAILURE_COOLDOWN_SECS=0 makes a failed run exit at once, not after ten minutes.
smoke:
    #!/usr/bin/env bash
    set -euo pipefail
    name="gm-ingest-smoke-$$"
    data="$(mktemp -d)"
    trap 'docker rm -f -v "$name" >/dev/null 2>&1 || true; rm -rf "$data"' EXIT
    docker run -d --name "$name" --user rabbitmq -p 127.0.0.1::5672 -p 127.0.0.1::15672 {{rabbitmq_image}} >/dev/null
    amqp_port="$(docker port "$name" 5672/tcp | head -n1 | sed 's/.*://')"
    api_port="$(docker port "$name" 15672/tcp | head -n1 | sed 's/.*://')"
    for _ in $(seq 1 60); do
        docker exec "$name" rabbitmq-diagnostics -q ping >/dev/null 2>&1 && break
        sleep 2
    done
    docker exec "$name" rabbitmq-diagnostics -q ping >/dev/null
    docker exec "$name" rabbitmq-plugins enable rabbitmq_management >/dev/null
    docker exec "$name" rabbitmqctl add_user groovemap groovemap >/dev/null
    docker exec "$name" rabbitmqctl set_user_tags groovemap administrator >/dev/null
    docker exec "$name" rabbitmqctl set_permissions -p / groovemap ".*" ".*" ".*" >/dev/null
    api="http://groovemap:groovemap@127.0.0.1:${api_port}/api"
    for _ in $(seq 1 60); do
        curl -fsS -o /dev/null "${api}/overview" 2>/dev/null && break
        sleep 2
    done
    for type in artists labels masters releases; do
        q="groovemap-discogs-${type}"
        # Same properties the service declares, or its own declare fails PRECONDITION_FAILED.
        curl -fsS -X PUT -H 'content-type: application/json' "${api}/exchanges/%2F/${q}" \
            -d '{"type":"fanout","durable":true,"auto_delete":false,"internal":false,"arguments":{}}'
        curl -fsS -X PUT -H 'content-type: application/json' "${api}/queues/%2F/${q}" \
            -d '{"durable":true,"auto_delete":false,"arguments":{}}'
        curl -fsS -X POST -H 'content-type: application/json' "${api}/bindings/%2F/e/${q}/q/${q}" -d '{}'
    done
    health_port="$((20000 + RANDOM % 20000))"
    for manifest in manifest-artists.json manifest-labels.json manifest-masters.json manifest.json; do
        RABBITMQ_HOST=127.0.0.1 RABBITMQ_PORT="$amqp_port" DISCOGS_ROOT="$data" HEALTH_PORT="$health_port" FAILURE_COOLDOWN_SECS=0 \
            cargo run --locked -- --local-manifest "contracts/extractor-smoke/v1/${manifest}"
    done
    mise exec -- python scripts/smoke_events.py --url "http://127.0.0.1:${api_port}"

# Rewrite the extractor-smoke expected streams from what the code publishes now, then pin their
# digests and counts in the manifests. By hand only, and review the diff: `just check` and CI
# only compare the pinned fixtures, and both steps refuse to write when CI is set.
smoke-fixtures:
    DISCOGS_SMOKE_BLESS=1 cargo test --all-features --locked --test extractor_smoke_fixture_test -- --ignored --exact bless_the_pinned_event_streams
    mise exec -- python scripts/refresh_smoke_manifests.py

coverage: bootstrap
    cargo clean
    if [[ "$(uname -s)" == Linux ]]; then export RUSTFLAGS="${RUSTFLAGS:+${RUSTFLAGS} }-C link-arg=-fuse-ld=bfd"; fi; mise exec {{cargo_llvm_cov_tool}} -- cargo llvm-cov --all-features --locked --lcov --output-path lcov.info

contract:
    mise exec -- python contracts/generate.py

contract-check:
    mise exec -- python contracts/generate.py --check

repository-check:
    mise exec -- python scripts/check-repository.py
    mise exec -- python scripts/check_error_logging.py
    mise exec -- python scripts/check_image_toolchain.py
    mise exec -- python scripts/check_audit_policy.py

# Keep: this focused policy test is the fast feedback path for publication-history
# tooling; `repository-tests` also retains it in the full repository gate.
publication-history-test:
    PYTHONDONTWRITEBYTECODE=1 mise exec -- python -m unittest discover -s tests -p 'test_publication_history.py'

repository-tests:
    PYTHONDONTWRITEBYTECODE=1 mise exec -- python -m unittest discover -s tests -p 'test_*.py'

# Keep: operators use this non-publishing rehearsal to produce sanitized-history
# evidence before the separately approved history cutover described in the runbook.
history-rehearsal source-repository output-directory:
    PLANNING_ARCHIVE_REPO="${PLANNING_ARCHIVE_REPO}" bash scripts/rehearse-publication-history.sh "{{ source-repository }}" "{{ output-directory }}"

build:
    cargo build --release --locked

install-check:
    test -x target/release/discogs-ingestion
    install_root="$(mktemp -d)"; trap 'rm -rf "${install_root}"' EXIT; install -m 0755 target/release/discogs-ingestion "${install_root}/discogs-ingestion"; "${install_root}/discogs-ingestion" --help >/dev/null

build-check:
    cargo check --all-targets --all-features --locked

unused-deps: bootstrap
    mise exec {{cargo_machete_tool}} -- cargo machete

license-check: bootstrap
    mise exec {{cargo_deny_tool}} -- cargo deny --log-level error check licenses bans sources

secret-scan:
    mise exec -- gitleaks git --redact --no-banner
    mise exec -- gitleaks dir . --redact --no-banner

audit: bootstrap
    mise exec {{cargo_audit_tool}} -- cargo audit

cyclonedx: bootstrap
    mise exec {{cargo_cyclonedx_tool}} -- cargo cyclonedx --format json

image:
    docker build --pull --tag discogs-ingestion:local .

bump-preview:
    mise exec -- python scripts/check_bump_preview.py

# Update Cargo metadata and changelog only; do not commit, tag, push, or publish.
bump:
    mise exec -- uvx --from commitizen==4.9.1 cz bump --files-only --changelog --yes --check-consistency

release-dry-run: check
    bash scripts/release-dry-run.sh

# CI's required publication-hygiene step, at the revision this repository pins reusable-ci.yml to.
# `--fetch` first proves the pinned SHA is the commit its `# vX.Y.Z` tag peels to in
# groovemap-music/automation, and fetches exactly that verified SHA (needs network).
hygiene *args:
    #!/usr/bin/env bash
    set -euo pipefail
    set -- {{args}}
    if [[ "${1:-}" == --fetch ]]; then
      pin="$(python3 -I -B scripts/verify_automation_pin.py --verify --print-pin reusable-ci.yml)"
    else
      pin="$(python3 -I -B scripts/verify_automation_pin.py --print-pin reusable-ci.yml)"
    fi
    cache="$(git rev-parse --git-common-dir)/publication-hygiene"
    script="$cache/$pin.py"
    if [[ "${1:-}" == --fetch ]]; then
      if [[ ! -s "$script" ]]; then
        mkdir -p "$cache"
        work="$(mktemp -d "$cache/fetch.XXXXXX")"
        trap 'rm -rf "$work"' EXIT
        git init --quiet --bare "$work/source"
        git --git-dir="$work/source" fetch --quiet --depth=1 --no-tags https://github.com/groovemap-music/automation.git "$pin"
        git --git-dir="$work/source" show "$pin:scripts/publication-hygiene.py" > "$work/script.py"
        mv "$work/script.py" "$script"
      fi
      exit 0
    fi
    if [[ ! -s "$script" ]]; then
      echo "ERROR publication hygiene for $pin is not fetched; run: just hygiene --fetch" >&2
      exit 2
    fi
    exec python3 -I -B "$script" "$@"
