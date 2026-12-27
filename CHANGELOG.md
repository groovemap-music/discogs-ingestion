# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

## v0.6.1 (2026-12-26)

### Release notes

This release stops a check from publishing an older Discogs dump as the current one. Upgrading is recommended before any full load.

Consumers treat each `extraction_complete` as the current dump and purge the rows it does not carry. In earlier releases, one Discogs year page that failed to load could make a check skip that year and take the newest version left, which could be an older dump. Retention had already deleted that version's marker, so it was published again and announced complete. A loader that does not compare `dump_version` would then overwrite newer rows with the older dump and purge the rows that dump lacks.

#### Behaviour changes

- **A failed or empty year page now fails the check, and the check is retried.** A year page that answers with an error status, cannot be fetched or read, or lists no dump files used to be skipped. Every year page a check reads must now be readable and list dump files, with one exception: the newest year's page may list nothing in January of that year, before its first dump is uploaded. The December dump of the year before is then the newest one.
- **The version never goes back.** `DISCOGS_ROOT` now holds `.discogs_high_water.json`, the newest version a check ever started. It is written before anything is downloaded. On the first start it is derived from the files already on disk, so an existing install keeps its mark. A check, restart or trigger that is offered an older version fails and publishes nothing, and an unfinished first load is resumed rather than replaced. Do not delete `.discogs_high_water.json`; retention never removes it.
- **A version already done publishes nothing.** A restart or check on a completed version no longer re-announces it. It fetches only that version's `CHECKSUM`. A data file whose published checksum has changed, because Discogs re-uploaded it, is downloaded and processed again on its own.

#### New settings

- **`DISCOGS_RELOAD_VERSION`** is new and optional, in `YYYYMMDD` form, and unset by default. It processes an older version on purpose, for example when Discogs withdraws the newest dump. Remove it once that run is done. After a deliberate reload, going back to the newer version needs that variable removed and a forced reprocess, because the newer version is already marked done. No existing setting changes.

### Fix

- **discogs**: never publish an older dump, and publish nothing for a version already done

## v0.6.0 (2026-12-25)

### Release notes

#### Breaking changes

These changes need action from existing deployments and callers. Each item says what to do.

- **`POST /trigger` needs a bearer token, and the operations console's extraction button stops working until it sends one.** The request needs `Authorization: Bearer <token>`, where the token is `TRIGGER_TOKEN` or the contents of the file `TRIGGER_TOKEN_FILE` names. It answers `401` with a wrong or missing token, and `503` while no token is set, in which case it starts nothing. Set a token, and send it from every caller. catalog-api's extraction trigger (`/api/admin/extractions/trigger`) and the deployment compose file do not send one yet, so the console's extraction button fails against this release until a catalog-api that sends the token ships and the compose file passes the same token to both services. `GET /health`, `GET /ready` and `GET /metrics` need no token.
- **The control server binds `HEALTH_BIND`, loopback by default, and CORS is gone.** The default is `127.0.0.1`; an address that does not parse also falls back to it. The image sets `HEALTH_BIND=0.0.0.0` so a published port reaches it, so publish that port on loopback (`-p 127.0.0.1:8000:8000`) or behind a trusted proxy. A browser page can no longer call the endpoints, because the service answers no cross-origin requests.
- **One malformed record now fails its file.** v0.5.1 skipped up to 100 malformed records per dump file and carried on. `DISCOGS_MAX_MALFORMED_RECORDS` now defaults to `0`, so the first malformed record fails the file: it sends no `file_complete`, is not marked completed, and the version sends no `extraction_complete`, so the run reports failure. The parser reads the whole file first, so the count is the file's total. See the count on `GET /health` as `malformed_records` per entity, on `GET /metrics` as `malformed_records_<entity>` and `malformed_records_total`, and in the state marker (`.extraction_status_<version>.json` in `DISCOGS_ROOT`) under `processing_phase.progress_by_file`, as `malformed_records` and `first_malformed_positions` (decompressed byte positions) per file, and in total as `processing_phase.malformed_records`. The first five are also logged at `warning`. Raising the limit accepts that many lost records per file. The default is `0` because a consumer purges the rows an extraction did not refresh once `extraction_complete` arrives, so a dropped record would become a deleted row downstream. Raise it only after deciding those records may be lost; the count still travels as `skipped_lines` in `file_complete` and `skipped_line_counts` in `extraction_complete`. A value that is not a whole number silently means `0`, so check the value you set.
- **Old complete dumps are deleted.** Once a version is fully downloaded, verified and extracted, dumps older than the newest `DISCOGS_KEEP_VERSIONS` complete versions (default `2`) are deleted from `DISCOGS_ROOT`: their four `.xml.gz` files, state marker and metadata entries, each logged with its path and size. A version still being processed, or not complete, is never deleted. To keep more, set `DISCOGS_KEEP_VERSIONS` to a larger number, and copy out any older dump you need before upgrading. `0`, a negative number or a value that is not a whole number stops startup.
- **A published `CHECKSUM` is required.** A version with no listed `CHECKSUM` file, or one that cannot be fetched or parsed, fails the run before a dump is downloaded, and a download that does not match it is discarded and fails. There is nothing to configure.
- **Bad dumps fail the run instead of completing.** A truncated, empty or non-dump file, a file whose parsed record count differs from its manifest's declared count, and a listing with no complete dump set now fail the run. Before, they could report success. Fix or re-fetch the dump, then reprocess with `force_reprocess`.
- **The library crate is `discogs_ingestion`.** It was `extractor`. A program that depends on the library must change its `use extractor::` paths. The binary and image keep the name `discogs-ingestion`.

#### Other changes

- A data event now writes the record's `id` once; before, the key appeared twice, which a strict consumer rejects. Every data event also carries `dump_version` (`YYYYMMDD`), equal to `extraction_complete.version`, and `file_complete` carries `skipped_lines`. These are additive fields in the v1 contract.
- **Record hashes do not change, so consumers do not rewrite rows.** `sha256` is still computed over the normalized record with its `id`, and `dump_version` sits outside the hash, so an unchanged record keeps its hash across this release and across dumps.
- A rules file that repeats a mapping key is now refused at load instead of one entry silently replacing the other.
- A dump file made of several gzip members is now read to the end.
- Extraction failures log the full cause chain, and a refused broker login names the user and vhost.

### Feat

- **contract**: stamp dump_version on every published Discogs record
- **retention**: delete old complete Discogs dumps, keeping DISCOGS_KEEP_VERSIONS

### Fix

- **security**: patch rustix memory-safety advisory (#32)
- **security**: update rustix to patched 1.1.6
- **discogs**: log run-completion lines only on success and one error summary on failure
- **downloader**: fail a run that finds no complete dump set instead of reporting success
- **deps**: move off yanked and flagged crates and make cargo audit deny warnings
- **image**: build on the toolchain just check runs and fail the check on drift
- **logging**: log the full error chain and name the broker target and an auth refusal
- **health**: require a token for /trigger, drop CORS, and listen on loopback by default
- **types**: write a data event's record id once and pin real-shape artist and label fixtures
- **manifest**: fail a run whose parsed record count differs from the manifest's declared count
- **docs**: document PUBLISH_MAX_RECORDS_PER_SEC and test the README lists every env var
- **docs**: keep quick-start dumps and state markers out of the repo
- **runtime**: retry a failed periodic check with backoff and report it on /health
- **runtime**: let SIGTERM and Ctrl+C stop the failure cooldown
- **docs**: add just smoke and point the quick start at it
- **parser**: count malformed records and fail the file past an operator limit
- **parser**: resync after a malformed record only on a record directly inside the root
- **parser**: fail truncated, empty and non-dump files instead of completing them
- **downloader**: require the published CHECKSUM before downloading a dump

### Refactor

- remove repo-split leftovers and rename lib crate to discogs_ingestion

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
