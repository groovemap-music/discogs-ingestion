# Discogs extraction architecture

`discogs-ingestion` has one composition root and one provider mode. It discovers the
latest complete monthly Discogs dump set, verifies published checksums, streams the XML,
normalizes records, applies optional quality policy, and publishes batched events.

```mermaid
flowchart TD
    L[List monthly dumps] --> C[Choose complete version]
    C --> D[Download and verify checksums]
    D --> P[Parse XML stream]
    P --> Q[Apply optional quality policy]
    Q --> N[Normalize Discogs records]
    N --> B[Batch events]
    B --> M[(RabbitMQ fanout exchanges)]
    M --> S[Persist progress and completion]
```

The default data root is `/discogs-data`. `PERIODIC_CHECK_DAYS` controls subsequent
checks. A failed initial run exits non-zero; a failed later check (periodic or triggered)
keeps the service up, reports `extraction_status: failed` with `503` on `/health`, and is
retried after 5 minutes, then with the wait doubling up to 6 hours until a check succeeds.
A retry repeats the failed check's `force_reprocess` flag. `DISCOGS_EXCHANGE_PREFIX`
defaults to `groovemap-discogs`. `--force-reprocess` forces the startup run, while
`POST /trigger` accepts an optional JSON `force_reprocess` boolean for a running service. Manual triggers and shutdown remain
local to this service. No MusicBrainz health endpoint, ordering rule, or shared lock
participates in a run.

## Never an older dump

Consumers treat each `extraction_complete` as "this is the current dump" and purge the rows
it did not carry. Publishing an older dump after a newer one would therefore delete everything
the newer dump added. Two rules keep a check from doing that.

**Every listing page must be read.** The listing check reads the index page and the pages of
the two newest listed years. The check fails, and is retried with the backoff above, when any
of those pages answers with an error status (a 404 too), cannot be fetched, has a body that
cannot be read, or lists no dump file. There is one exception: the newest listed year's page
may list nothing while the date (UTC) is in January of that year, because its first dump may
not be uploaded yet; the December dump of the year before is then the newest one. A year that
is not on the index page yet is simply not read. A month that is still being uploaded (fewer
than its four data files and `CHECKSUM`) is passed over for the newest complete one, as before.

**The version never goes back.** `DISCOGS_ROOT` keeps a high-water mark: the newest version a
check ever started, not only completed. It is recorded in `.discogs_high_water.json` when a run
commits to a version, before anything is downloaded, and retention never deletes that file. It
is also derived from what is on disk (every `.extraction_status_<version>.json` name, every
`discogs_<version>_<type>.xml.gz` file and every `.discogs_metadata.json` entry), so an install
from before the file existed, or a marker in a format that no longer parses, still holds it.
A check, restart or trigger (forced or not) that is offered an older version fails with
`Refusing to process Discogs version ...` and publishes nothing. That happens when the newest
version's year page is empty in January, or when its listing is short of a file for a while.
It covers a first load that has not finished as well: until version N completes, every check
retries N and never falls back to an older version. Each failed check is retried with backoff,
and the newer version is resumed once it is listed again. A one-shot `--local-manifest` run goes
through the same guard, so staging an older fixture into a data root that holds a newer dump
needs the same explicit choice.

To load an older version on purpose, for example because Discogs withdrew the newest dump,
set `DISCOGS_RELOAD_VERSION=<YYYYMMDD>`. Every check then selects exactly that version from
the listing (the check fails if it is not listed as a complete set). If that version already
completed and its marker is still on disk, add `FORCE_REPROCESS=true` or trigger with
`force_reprocess`. The high-water mark stays where it is. Remove the variable once the run is
done, or every later check keeps selecting that version. Going back to the newer version
afterwards needs `DISCOGS_RELOAD_VERSION` removed and a forced reprocess, because the newer
version is already marked done.

**A version already done publishes nothing.** A check that finds the version completed in its
state marker downloads nothing, hashes nothing and publishes nothing. It fetches only that
version's small `CHECKSUM` file, to see if Discogs re-uploaded a file under the same version.
If one file's published checksum differs from the checksum of the bytes it was processed from,
that file alone is downloaded, verified and processed again, and the version's
`extraction_complete` is sent once more with its original `started_at`. A `CHECKSUM` that
cannot be read fails the check, because a re-upload cannot be ruled out. A marker from before
checksums were recorded cannot be compared, and its version is skipped with a warning.

## Whole-file parsing

The parser counts a dump as read only when the whole file was read. It fails the file,
so no record and no `file_complete` is sent and the state marker does not mark it
Completed, when:

- reading the file or the gzip stream fails: a truncated download, a missing or bad CRC
  trailer, or bytes that are not gzip
- the root element is not the one the data type's dump uses (`<artists>`, `<labels>`,
  `<masters>` or `<releases>`), as with an HTML error page or another type's dump. This
  is checked when the root opens, so a wrong file fails before any record is published.
- input ends before that root element closes
- an XML error falls outside the root element, or a second top-level element follows it
- the dump yields no records

These failures, the malformed-record limit and a manifest's declared count are all
checked before any record of the file is published (see
[Checked before publishing](#checked-before-publishing)).

Gzip files with several members (from `pigz` or `cat a.gz b.gz`) are read to the end.
Inside the root element, a malformed record is dropped whole, and parsing resumes at the
next record directly inside the root element. Elements with the record's name nested
inside it, such as a label's `<sublabels><label>`, are never taken for records. An end tag
that matches no open element is read as the end of the innermost one, but it never ends
the root element: only the root's own end tag (`</artists>`, `</labels>` and so on) does
that.

## Checked before publishing

Every file is read twice. The first read, the check, parses the whole file and publishes
nothing. Only if it passes is the file read again and published. It passes when the whole
dump was read (see [Whole-file parsing](#whole-file-parsing)), its malformed records are
within `DISCOGS_MAX_MALFORMED_RECORDS`, and, for a local manifest, its records add up to the
declared count. A file that fails the check publishes nothing at all: before this, a file
that failed at the end had already published every good record, and every retry published
them again.

While a file is being checked, `GET /health` lists it under `checking_files`, and the log
says `Checking <file> end to end before publishing any of it` and, when done, how long it
took and what it found. The check stops at a shutdown signal, and it lets other tasks run as
it goes, so `/health` keeps answering.

**What the check adds.** Measured on an Apple M1 Pro with a release build, on a generated
releases dump of 120,000 records (356 MB of XML, 74 MB gzip, no real data): the check took
3.7 to 3.8 s, about 94 MB of XML per second or 32,000 releases per second; gzip alone took
0.5 s of that. Re-measured after the replacement tracking below was bounded: unchanged
within noise. The time scales with the decompressed size of the dump, at about 94 MB of XML per
second. The recorded Discogs listing (`tests/fixtures/discogs_listing/recorded/year_2026.html`)
shows the December 2026 releases dump at 10.6 GB of gzip. The generated dump compressed 4.8 to 1
(356 MB to 74 MB), which would make that dump about 51 GB of XML and the check about 9 minutes.
Real XML may compress better, and then it holds more XML and takes longer in proportion: at 8 to 1
it would be about 85 GB and 15 minutes. Divide the decompressed size by 94 MB/s for your own dump.
The other three dumps are a few hundred MB of gzip each and add seconds to a minute or two. A
slower host takes longer in proportion. To repeat the measurement, time
`XmlParser::checker` over a generated dump with `cargo build --release`.

**A refused file is remembered.** The check's result depends only on the file's bytes and on
the parser, so it is recorded in the [state marker](state-marker-system.md) under
`processing_phase.file_checks`, against the file's verified SHA-256 and the release that
checked it. While both are unchanged:

- a refused file is refused again without being read, so retries and restarts cost nothing
  and publish nothing. The log says `Refusing ... again without reading it`, `/health`
  answers `503` and lists the file under `refused_files` with the reason, and
  `processing_phase.progress_by_file` shows the file as `failed`. The reason is added to
  `processing_phase.errors` once, not on every retry;
- a file that passed is not checked again when a later step fails (a broker error, a
  restart part-way through publishing), and only the publishing read runs.

The limit and the declared count are applied to the recorded counts on every run, so raising
`DISCOGS_MAX_MALFORMED_RECORDS` takes effect at the next run without reading the file again.
The file is read again when:

- its bytes change: Discogs re-uploads it, or it is downloaded again with other bytes;
- an operator calls `POST /trigger` (with or without `force_reprocess`): a triggered run
  forgets every recorded check and reads every file it processes in full. The retries of a
  failed trigger do not;
- another release of discogs-ingestion runs (a recorded check names the release that made
  it), so a parser fix reads a refused file again.

A failure that does not come from the bytes is never recorded: a file that cannot be opened,
a disk read error, a shutdown during the check. Neither is a check of a file whose checksum
was not verified; that file is checked again on every run.

## Malformed records

A malformed record is never published, but it is not silent. The parser reads the whole
file and counts its malformed records, one per record however many errors it holds. An
XML error between records counts as one too, since the parser cannot tell a stray tag from
a record whose start tag it could not read. The first five are each logged at `warning`
with their decompressed byte position and the error, followed by a `warning` summary with
the count and those positions. The count is also reported:

- in the [state marker](state-marker-system.md), per file as `malformed_records` and
  `first_malformed_positions` under `processing_phase.progress_by_file`, and in total as
  `processing_phase.malformed_records`;
- on `GET /health` as `malformed_records` per entity, and on `GET /metrics` as
  `malformed_records_<entity>` and `malformed_records_total`;
- in `file_complete` as `skipped_lines`, and in `extraction_complete` as
  `skipped_line_counts` per entity, beside `total_processed` and `record_counts`. The
  names are shared with the MusicBrainz producer, whose unit is an unparsable dump line,
  so consumers read one shape from both sources (see the
  [event contract](../contracts/catalog-events/README.md)).

A file with more malformed records than `DISCOGS_MAX_MALFORMED_RECORDS` (default `0`)
is refused by its check, so none of its records is published. It publishes no
`file_complete`, is not marked Completed, records the reason in `processing_phase.errors`,
and the version publishes no `extraction_complete`, so the run reports failure. This
matters because consumers purge the rows an extraction did not refresh once
`extraction_complete` arrives: a dropped record would otherwise become a deleted row
downstream. Raise the limit only after deciding those records may be lost; the count is
still published with the completion events. For the same reason `extraction_complete` is
never sent with a zero or missing count for a type it covers; that run fails instead, and
reprocessing the version with `force_reprocess` repairs it.

## Empty records, records without an id, and replaced bytes

Three more kinds of record are counted, logged and reported apart from malformed records:

- **Empty records**: a record element with no fields at all (`<artist/>`,
  `<artist></artist>`, `<artist>just text</artist>`). Dropped: there is nothing to publish.
- **Records without an id**: no `id` attribute (releases, masters) and no `<id>` child
  (artists, labels), or an empty one. Dropped: consumers key every record by its id, and
  before this every such record was published under the one id `unknown`, each overwriting
  the last.
- **Records with replaced bytes**: a record whose text held bytes that are not valid UTF-8.
  They are replaced by U+FFFD and the record **is published**: a damaged character in a
  text field is not a lost record. A U+FFFD that is in the dump itself is not counted.
  Where each replacement landed is tracked in runs that never cross a `<`, drained at every
  parser event, so a long damaged stretch costs bounded memory (at most 131,072 runs, about
  3 MiB; one damaged text node is one run), and damage in a dropped record or between
  records is never credited to the next record.

The first five of each kind are logged at `warning` with their decompressed byte position,
and a `warning` summary gives the counts. They are reported in the state marker per file as
`empty_records`, `records_without_id` and `records_with_replaced_bytes`, on `GET /health` as
the objects of the same names (per entity and in total), and on `GET /metrics` as
`empty_records_total`, `records_without_id_total` and `records_with_replaced_bytes_total`.
Records that the data-quality skip rules drop (`DATA_QUALITY_RULES`) are not in
`total_processed` or `record_counts`, which count the records sent. They are announced
apart, in `file_complete` as `rule_skipped_records` and in `extraction_complete` as
`rule_skipped_record_counts`, and kept in the state marker as `rule_skipped_records` per file.

The dropped ones also count in `skipped_lines` and `skipped_line_counts`, since they are
records of the file that were not sent, and as present in the file for a declared count.

None of the three counts against `DISCOGS_MAX_MALFORMED_RECORDS`, and none refuses a file
on its own. No real Discogs dump has been checked for them, and the limit defaults to `0`:
counting them would refuse, on its first empty or id-less record, a dump that loads today.
Dropping them refuses nothing, and a dump that loads today still loads. Watch the counts
after a full load; if real dumps turn out never to hold them, counting them against the
limit is a later decision.

## One-shot local smoke input

Released-image integration tests may explicitly select the operator/test-only local
manifest seam:

```bash
discogs-ingestion --local-manifest /fixtures/manifest.json
```

`LOCAL_MANIFEST` is the equivalent container configuration. This mode accepts the
versioned `groovemap.discogs-extractor-smoke` single-file manifest, verifies its relative
input path and SHA-256, stages the file under `DISCOGS_ROOT`, and runs it once through the
same parse, normalization, RabbitMQ publication, state-marker, and completion code used by
normal extraction. It exits after that run and never lists or downloads public Discogs
dumps. Missing inputs, malformed or unsupported manifests, path escapes, and checksum
mismatches stop the run before parsing or publication.

Completion is scoped to the types the run extracted. A one-shot manifest extracts only its
own data type, so its `extraction_complete` goes only to that type's exchange. Exchanges for
the other types are not published to, so they do not need bound queues and cannot fail the
run. The selected type's exchange must have a bound queue: if it has none, the broker returns
the message as unroutable, the run reports failure, and the process exits 1. This fails
closed rather than acknowledging a completion that no consumer received. A full periodic or
initial run extracts all four types and still broadcasts `extraction_complete` to all four.
The scope is deliberate. Consumers of a type start a stale-row purge when that type's
completion lands, so broadcasting to an unextracted type would purge rows the run never
refreshed.

The default invocation does not select this seam: it still discovers the latest complete
monthly set (artists, labels, masters, releases, and the published checksum file), performs
HTTP acquisition, and enters the normal periodic-check loop. The canonical tiny manifest
and its synthetic release input live under `contracts/extractor-smoke/v1/`; deployment
tests should mount a reviewed immutable copy of that directory rather than introduce a
second fixture format.

The released container also packages that directory at
`/usr/share/discogs-ingestion/contracts/extractor-smoke/v1/`, so a digest-pinned image can
run its own fixture without any source checkout. Operators still have to pass
`--local-manifest /usr/share/discogs-ingestion/contracts/extractor-smoke/v1/manifest.json`
explicitly; the image sets no local-manifest default.

The directory is a complete four-type dump: `manifest-artists.json`, `manifest-labels.json`,
`manifest-masters.json` and `manifest.json` (releases) each stage one synthetic record
stamped `20000101`. Four `--local-manifest` runs, one per manifest, finish one whole dump
with exactly one `extraction_complete` per type; see `contracts/extractor-smoke/README.md`.

`just smoke` automates this against a disposable RabbitMQ: it binds a queue to each of the four
exchanges, runs the four manifests, prints the events each queue received and fails unless they
match the fixture and carry one `extraction_complete` each.

## The canonical `media` block

Normalization attaches a `media` block to every `releases` record, alongside the raw
`formats` list Discogs reported. `src/discogs/media.rs` maps that provider-shaped list
onto the media-neutral vocabulary vendored at
`contracts/catalog-events/vocab/media-taxonomy.json` -- one entry per physical or
digital unit, each carrying a canonical family and medium, size/speed/channel/codec
attributes, and release-level facts (kind, edition, packaging, container) -- so every
consumer reads one shape rather than re-deriving it from Discogs' free-text formats and
descriptions. The block is attached before the content hash is computed, so the hash
covers it. See [ADR 0007, "Canonical media taxonomy and media-neutral product
core"](https://github.com/groovemap-music/design/blob/main/docs/adr/0007-canonical-media-taxonomy.md)
and `contracts/catalog-events/README.md`.

`media` is **additive within v1**: it does not change the event schema or any existing
field, and a consumer that does not read it is unaffected.
`contracts/catalog-events/definitions/discogs.json` documents the exact shape via
`fixture_payloads.releases`, which pairs a representative `formats` payload with the
`media` block the mapper produces for it.

## The canonical `identifiers` and `companies` blocks

Normalization attaches two more canonical blocks to every `releases` record, computed from
the same normalized record and attached in the same place, before the content hash.
`src/discogs/identifiers.rs` and `src/discogs/companies.rs` map the release's raw identifier
and company lists onto the closed vocabularies vendored at
`contracts/catalog-events/vocab/identifier-types.json` and
`contracts/catalog-events/vocab/company-roles.json`. See [ADR 0011, "Catalog identifiers,
manufacturing credits, and release
country"](https://github.com/groovemap-music/design/blob/main/docs/adr/0011-catalog-identifiers-and-manufacturing-credits.md).

`identifiers` carries one entry per source identifier, in source order, each with a canonical
type (`barcode`, `matrix_runout`, `label_code`, `rights_society`, `asin`, `other`, or
`catalog_number`), the value as received, and the raw Discogs type string under
`source.type`. A `catalog_number` entry has no raw identifier string behind it: it is lifted
from the non-empty `catno` each label entry carries, and its `source.field` says so. The
block also carries the sorted `types` it contains, the sorted `aliases` the release mints --
`barcode` from a barcode, `catalog_number` from a catalogue number, and `matrix` from a
run-out inscription, each normalised by the rule its namespace declares -- and
`unmapped.types`, the raw type strings the vocabulary did not recognise.

`companies` carries one entry per source company, in source order, each with the name, the
Discogs label id, the raw `entity_type_name` preserved verbatim as `role`, the vocabulary's
`role_category` for it, the company's own catalogue number, and the numeric relationship code
under `source.entity_type`. The issuing label is not here: it is a label relation, not a
company credit, and `labels` stays exactly as it was. The block also carries the sorted
`role_categories` it contains and `unmapped.roles`.

Each block takes the key its raw list held, which is the field name ADR 0011 gives the event
and the path the persistence contract indexes. Nothing is dropped: every raw value survives
inside the block, and an entry the vocabulary does not recognise maps to `other` and is
additionally recorded under `unmapped`, where the `identifier-type-not-recognized` and
`company-role-not-recognized` quality rules surface it. A release carrying neither list still
carries both blocks, empty, so no consumer has to branch on a missing key.

Both fields are **additive within v1**, like `media`: the event schema and every existing
field are unchanged. `fixture_payloads.releases` in
`contracts/catalog-events/definitions/discogs.json` documents the exact shape of each.
