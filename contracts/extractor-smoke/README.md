# Discogs extractor smoke contract

`v1/manifest.json` is the extractor-owned, released-image smoke-test contract.
It pairs one deterministic, gzip-compressed Discogs-shaped input with the
RabbitMQ event stream the normal extraction pipeline must publish.
The v1 stream covers the file-level `data` and `file_complete` events emitted
by `process_single_file`; run-level `extraction_complete` is outside its scope.

The record is synthetic and was authored for this repository. It contains no
Discogs dump data, user data, or credentials and is distributed under the
repository's MIT license. Consumers should read the fixture directly from a
reviewed release or immutable repository commit rather than copying production
or private data into their own repositories.

## Comparing an event stream

Parse each line of `v1/expected-events.ndjson` as JSON and preserve line order.
Apply the manifest's `semantic_normalizer` to the observed stream before
comparing JSON values:

1. For an event whose `type` is `file_complete`, replace `timestamp` with
   `2000-01-01T00:00:00Z`.
2. Do not remove, rename, sort, or otherwise rewrite any field or event.

The timestamp is the only nondeterministic field in this single-file contract.
JSON object member order is not significant; event order and array order are.
The expected events otherwise pin the producer's normalized payload, content
hash, completion signal, and catalog-event schema version.

## Running the four types as one dump

`v1/manifest.json` and its releases input are a single-file contract, and released-fixture
and media smokes pin them, so they change only with the producer's event contract: the
`data` events in the expected streams carry `dump_version` (`20000101`, the dump stamp), the
`file_complete` events carry `skipped_lines` (0 for these clean inputs), and each manifest
records the event schema digest. A single-file run
completes only the type it extracted (a stale-row purge starts on a type's
`extraction_complete`, so signalling an unextracted type would purge rows nothing
refreshed). A releases-only fixture therefore can never finish a whole import, and a gate
that requires all four types recorded for one version has nothing to wait on.

So the directory also holds a one-record synthetic input per remaining type, all with the
dump stamp `20000101`, each with its own single-file manifest and expected stream in the
same contract shape:

| type | manifest | input | expected events | exchange |
|---|---|---|---|---|
| artists | `v1/manifest-artists.json` | `v1/discogs_20000101_artists.xml.gz` | `v1/expected-events-artists.ndjson` | `groovemap-discogs-artists` |
| labels | `v1/manifest-labels.json` | `v1/discogs_20000101_labels.xml.gz` | `v1/expected-events-labels.ndjson` | `groovemap-discogs-labels` |
| masters | `v1/manifest-masters.json` | `v1/discogs_20000101_masters.xml.gz` | `v1/expected-events-masters.ndjson` | `groovemap-discogs-masters` |
| releases | `v1/manifest.json` | `v1/discogs_20000101_releases.xml.gz` | `v1/expected-events.ndjson` | `groovemap-discogs-releases` |

Run all four as one dump, against one shared data directory as deployment does, with four `LOCAL_MANIFEST` (or `--local-manifest`) runs, one per
manifest, in any order. Each run publishes its type's `data` and `file_complete` events
and then one `extraction_complete` for that type's exchange only, all carrying version
`20000101`. Together that is exactly one completion per type. This needs no new extractor
mode: the existing single-file local-manifest path is used unchanged, and every
type's exchange must have a bound queue while its run executes.
`tests/extractor_smoke_fixture_test.rs` runs all four through the production path and
asserts the four completions.

The artist, label and master records carry no cross references and the contract needs
none, so they are independent of the release record. All four files are packaged in the
image under `/usr/share/discogs-ingestion/contracts/extractor-smoke/v1/`.

Compare each stream with the normalizer described above.

## Regenerating the expected streams

When the producer's event contract changes, `just smoke-fixtures` reruns each manifest's input
through the production path, rewrites its expected stream (normalized as above, one key-sorted
JSON object per line) and pins the new stream, input and schema digests and the event count in
the manifest. It accepts whatever the code publishes, so review the diff as the contract change
it is. It is never part of `just check` or CI, which only compare the pinned files, and it
refuses to write when `CI` is set.
