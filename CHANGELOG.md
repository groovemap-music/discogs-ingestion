# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

## v0.5.1 (2026-12-07)

### Release notes

This is a dependency-only release with no change to behaviour. The sha2 hashing crate moves to 0.11.3, and the Rust base image used to build the container is pinned to a newer digest. Operators do not need to change configuration.

The container image is published as a linux/amd64 and linux/arm64 image index. Pin the image index digest rather than a per-platform digest, so that each host pulls the image built for its own architecture.

The release also upgrades serde_json to 1.0.157, which fixes RUSTSEC-2026-0649 and RUSTSEC-2026-0650, so the dependency audit passes again. This does not change behaviour.

## v0.5.0 (2026-12-02)

### Release notes

Extraction failures now log the full cause chain, for example a permission error while staging data, instead of a bare "Failed to download Discogs data".

The packaged extractor-smoke fixture is now a complete, tiny four-type dump. Beside the existing releases input it carries one-record synthetic artists, labels and masters inputs with the same dump stamp, each with its own manifest and expected event stream, so four `--local-manifest` runs finish one whole dump and signal `extraction_complete` once per type. The v1 releases manifest and input are unchanged.

Building it also exposed a real bug: the version's state marker lives in the shared data directory, so once the first run completed version `20000101`, every later run saw the version as already processed and skipped its own input without publishing or signalling completion. A completed marker now only skips a version when every input file offered has already been processed. A run that brings a file the version has not processed reopens the marker and processes just that file, and a true re-run of an already processed file still skips.

### Feat

- **contract**: package a complete four-type extractor-smoke fixture

### Fix

- **extraction**: process a new input file of an already completed version
- **logging**: log the full error chain of a failed extraction

## v0.4.2 (2026-12-01)

### Release notes

This release publishes the container image as a linux/amd64 and linux/arm64 image index, and the image's provenance attestation covers that index. Operators should pin the image index digest rather than a per-platform digest, so that each host pulls the image built for its own architecture.

### Fix

- **discogs**: scope extraction_complete to types the run extracted
- **logging**: include the binary crate in the log filter
- **release**: keep breaking changes below 1.0 with major_version_zero

## v0.4.1 (2026-11-06)

### Release notes

Publisher confirms are pipelined and publishing is paced. The quality report counts what the filters repaired, and rules a filter shadows are retired, so 7 rules remain.

### Fix

- **rules**: report filter repairs and retire rules a filter shadows
- **publisher**: share one pacing bucket across all publishers
- **publisher**: bound the publish send and pace publishing
- **logging**: emit the shared GrooveMap JSON log schema
- **deps**: bump rustls-webpki and webpki-root-certs for RUSTSEC-2026-0382 and RUSTSEC-2026-0383 (gm-discogs-ingestion-gue)
- **deps**: patch quinn-proto and rustls security advisories
- **build**: move sccache wrapper out of committed cargo config (#9)

### Refactor

- **state-marker**: drop MusicBrainz filename handling from extract_data_type
- **types**: drop MusicBrainz-only ReleaseGroups from the Discogs extractor

### Perf

- **publisher**: pipeline publisher confirms per batch

## v0.4.0 (2026-10-03)

### Feat

- **contracts**: carry the identifiers and companies blocks in release fixtures
- **discogs**: attach the canonical identifiers and companies blocks
- **contracts**: vendor the identifier and company-role vocabularies

### Fix

- **logging**: include deployment environment in JSON events

## v0.3.1 (2026-09-14)

### Fix

- **release**: recover the v0.3.0 publication rejected before workflow admission

## v0.3.0 (2026-09-14)

The `v0.3.0` workflow failed before publishing artifacts or images. The tag is
retained as an immutable record of that release attempt.

### Feat

- **image**: package local smoke contract
- **extractor**: add local manifest input seam
- **telemetry**: span the extraction path and propagate context to consumers
- **telemetry**: export OTLP traces from the tracing subscriber
- **telemetry**: emit process and tokio runtime gauges
- **telemetry**: port wave-2 runtime metrics and tracing
- **build**: cache Rust compilation with sccache

### Fix

- **telemetry**: let one test own the runtime the tokio gauges report on
- **ci**: accept commitizen's no-eligible-commits bump-preview state
- **deps**: refresh rust:1.98-slim digest and pin Python 3.14.7 (#3)

### Refactor

- **runtime**: remove narrating orchestration comments

## v0.2.1 (2026-09-04)

### Fix

- **image**: copy the vendored media taxonomy into the builder stage

## v0.2.0 (2026-09-04)

### Feat

- **contracts**: carry the media block in release fixtures and document it
- **rules**: flag Discogs format names the media taxonomy does not know
- **media**: add the Rust media mapper and attach the canonical media block
- **contracts**: fail contract-check on vendored taxonomy drift
- **contracts**: vendor the media taxonomy
- **telemetry**: export OTLP metrics from the extraction pipeline

### Fix

- **discogs**: invalidate Docker library cache
- **discogs**: seed Docker library target
- **toolchain**: bind pinned tools through mise
- **split**: freeze provider compatibility baseline

### Refactor

- **discogs**: make repository provider-exclusive
- **contracts**: generate source-owned v1 exports
- **runtime**: partition provider-owned modules

## v0.1.1 (2026-08-31)

### Fix

- **release**: use supported files-only flag
- **ci**: accept release-boundary bump states

## v0.1.0 (2026-08-31)

The `v0.1.0` workflow failed before publishing artifacts or images. The tag is
retained as an immutable record of that release attempt.
