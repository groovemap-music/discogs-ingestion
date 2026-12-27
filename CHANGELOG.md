# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

## v0.7.0 (2026-12-27)

### Release notes

This release changes what a dump file publishes and what the completion events count. Read "Upgrading from v0.6.1" and "Breaking changes" before the next full load.

#### Upgrading from v0.6.1

Each step was checked against the code of this release and of v0.6.1.

1. **Stop v0.6.1 any way you like, then start this release; nothing needs migrating.** v0.6.1 does not stop in the middle of a file on a SIGTERM: it stops starting new files, finishes the file it is reading (for the releases dump, hours), and exits only then, so a container stop ends in a kill when its grace period runs out. That is safe. A file is marked Completed only after its `file_complete` is sent, and starting a file resets its record, so a killed file is read and sent again from its first record by this release, never taken as finished; consumers handle a record sent twice by its `id` and `sha256`. Files that had finished are skipped. The state marker gains `processing_phase.file_checks` and new per-file counts, all defaulted, so a marker from v0.6.1 still loads.
2. **Allow for the check pass.** Every file is now read once without publishing anything, and only if it passes is it read again and published. The check ran at about 94 MB of XML per second (measured on one machine, an Apple M1 Pro, on a generated releases dump of 120,000 records, 356 MB of XML), so its time is the dump's decompressed size divided by that rate. The recorded Discogs listing shows the December 2026 releases dump at 10.6 GB of gzip; at the generated dump's 4.8 to 1 compression that is about 51 GB of XML and about 9 minutes, and at 8 to 1 about 85 GB and 15 minutes. The other three dumps add seconds to a couple of minutes. A slower host takes longer in proportion. `GET /health` lists a file being checked under `checking_files`.
3. **A refused file now publishes nothing, and stays refused.** A file over `DISCOGS_MAX_MALFORMED_RECORDS` (default `0`), with a truncated gzip or an unclosed root, or whose records do not add up to a manifest's declared count, used to publish its good records and then fail, and every retry published them again. Now none of its records is published. The refusal is remembered against the file's checksum and this release's version, so a retry or restart does not read it again: `GET /health` answers `503` and lists it under `refused_files` with the reason. It is read again when its bytes change, on `POST /trigger`, or when another release runs. A first run of this release therefore re-checks every file that v0.6.1 had not finished.
4. **Consumers: `total_processed` and `record_counts` now count what was sent.** In v0.6.1 they held the parsed count, including the records the skip rules (`DATA_QUALITY_RULES`) dropped, which the contract says they must not. A consumer that compared them with its own tally of data events received more than was announced; after the upgrade the two agree. If you use skip rules, those counts drop by the skipped records. The skipped records are reported in two new fields: `rule_skipped_records` on `file_complete` and `rule_skipped_record_counts` on `extraction_complete`. Both are optional and additive in v1.
5. **Consumers that validate events against the schema: it is stricter.** `dump_version` and `extraction_complete`'s `version` must match `^[0-9]{8}$`, and a release's `labels[].id` must be a string. The producer already sent exactly these, so real events still validate; the fixtures and the schema now say so. Take the new schema from `contracts/catalog-events/v1` and regenerate any binding.
6. **Orchestrators: the service stops when it cannot bind its control port.** It used to log the error and run on with no `/health`. It now exits with status 1 at startup if `HEALTH_PORT` is taken, so a restart policy loops until the port is free. A `--local-manifest` run is one-shot and binds no port at all.
7. **Going back to v0.6.1.** The marker's extra fields are ignored by v0.6.1 and nothing needs deleting. v0.6.1 does not know the check: a file this release refused is read and published up to its defect again, which is the behaviour this release removes.

#### Breaking changes

These changes need action from existing deployments and consumers. Each item says what to do.

- **A file that fails its check publishes none of its records.** Retries and restarts do not read it again until its bytes, the release or `POST /trigger` change that. Fix or re-fetch the dump, or raise `DISCOGS_MAX_MALFORMED_RECORDS` knowing that records are lost.
- **`total_processed` and `record_counts` count records sent, not records parsed.** They drop by the records the skip rules removed, which `rule_skipped_records` and `rule_skipped_record_counts` now report. Compare them with the data events you received, not with the dump.
- **The event schema is stricter:** `dump_version` and `version` must be `YYYYMMDD`, and `labels[].id` is a string. Update a validator or binding that predates this release.
- **Records without an id are no longer published.** v0.6.1 published every one of them under the shared id `unknown`, each overwriting the last. Now they are dropped and counted (`records_without_id`, and in `skipped_lines`). If a past dump held any, the one `unknown` record they left is not refreshed again, and no operator action is needed: after the next complete load, `discogs-sql-loader` deletes its row with the other stale rows of that dump, and `discogs-graph-enricher` keeps its node but marks it `removed_from_discogs` (and `removed_in_dump`), as it marks every record a dump no longer carries. Readers that skip removed records skip it too. Whether any real dump held such a record has not been checked; the new `records_without_id` count will show it.
- **The service exits with status 1 when `HEALTH_PORT` cannot be bound**, instead of running on with no `/health`.

#### Behaviour changes

- **One SIGTERM ends a run.** The run stops between batches (at once while it lists or downloads), saves its state marker and exits. No `file_complete` or `extraction_complete` is sent for what was cut short. A second signal still exits at once, with status 143 or 130.
- **More bad records are counted.** Record elements with no fields, records with no id, and records whose text held invalid UTF-8 are counted apart from malformed ones, logged (the first five of each, at `warning`) and shown on `GET /health` and `GET /metrics`. The first two are dropped and are included in `skipped_lines`; the third is published with U+FFFD in place of the bad bytes. Before, an id-less record was published under the shared id `unknown`. None of the three counts against `DISCOGS_MAX_MALFORMED_RECORDS`, since no real dump has been checked for them, so no dump that loads today is refused for them. Watch the counts after a full load.
- **A stopped file is joined before it returns.** The normalizer, batcher and publisher no longer keep running after a file stops on an error.
- **`--help` lists the variables a first run needs**, including `RABBITMQ_HOST`, `RABBITMQ_USERNAME`, `DISCOGS_ROOT` and `DISCOGS_MAX_MALFORMED_RECORDS`. The unused `config`, `encoding_rs` and `encoding_rs_io` crates are gone.

### Fix

- **discogs**: join every stage before a stopped file returns, and give the contract fixtures real values
- **discogs**: stop on the first SIGTERM, and tidy startup, help and docs
- **discogs**: announce the number of records actually sent
- **discogs**: bound the UTF-8 replacement tracker and credit each record once
- **discogs**: check a whole file before publishing any of it, and count every bad record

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
