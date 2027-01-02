# Discogs catalog event contract

This repository owns the Discogs `groovemap.catalog-events/v1` producer contract.
The maintained source is `definitions/discogs.json`; `v1/` contains the generated
manifest, Python binding, JSON fixtures, and shared event schema.

```bash
just contract
just contract-check
```

The contract preserves the `groovemap-discogs` exchange prefix and the artists, labels,
masters, and releases vocabulary. Consumer repositories promote artifacts from a
reviewed immutable commit rather than editing generated output.

## Control event skipped counts

`file_complete` carries `skipped_lines`: the file's records that were dropped and never
published because of what they hold: malformed records, which held an XML error, and record
elements with no fields or no id. `total_processed` counts only the records that were sent. `extraction_complete` carries `skipped_line_counts`, the same count per
entity type, beside `record_counts`. The names are shared with the MusicBrainz producer,
whose unit is an unparsable JSONL line, so a consumer reads one shape from both sources:
for both, the field counts source records that were lost before publication.

Records the data-quality skip rules drop (`DATA_QUALITY_RULES`) parsed fine, so they are not
in `skipped_lines`; they are also not sent, so they are not in `total_processed` or
`record_counts`. `file_complete` carries them as `rule_skipped_records`, and
`extraction_complete` per entity type as `rule_skipped_record_counts`. Both fields are
additive within v1 and default to 0 or empty when absent. So `total_processed` always equals
the data events published for the file, and a consumer can compare what it received with
what was announced.

A file with more malformed records than the producer's `DISCOGS_MAX_MALFORMED_RECORDS`
(default 0) fails and sends neither event, and publishes none of its records. Under the
default a non-zero count is therefore only records with no fields or no id, which never fail
a file; otherwise an operator raised the limit and accepted the loss.
`extraction_complete` is never sent with a zero or missing `record_counts` entry for a type
it is sent to.

Both fields are additive within contract v1. `schemas/event.schema.json` declares them,
since the control schemas reject unknown properties, without making them required, so a
message published before they existed still validates and a consumer must treat their
absence as unknown. `just contract` writes their names into the generated bindings
(`SKIPPED_LINES_FIELD`, `SKIPPED_LINE_COUNTS_FIELD`), and `just contract-check` fails if the
schema stops declaring them or makes them required.

## The `dump_version` field

Every `data` event carries `dump_version`, the version (`YYYYMMDD`) of the Discogs dump the
record was extracted from. It equals the `version` of the run's `extraction_complete` event,
so a consumer can tell an older record from a newer one. It is an envelope field, outside the
`sha256` content hash: a record that is unchanged between dumps keeps its hash.

`dump_version` is **additive within v1**: the event schema declares it optional, so records
published before it was added still validate. The name matches the MusicBrainz producer's.
When present it is a `YYYYMMDD` string (the schema's `pattern` is `^[0-9]{8}$`), as is
`extraction_complete`'s `version`; the fixtures carry `20000101`. A release's `labels[].id` is a
string, the XML attribute as read, never an integer; the schema declares it and the release
fixture uses `"895"`.
`just contract-check` fails if the schema stops declaring it or makes it required.

## The `media` field

Every `releases` event carries a `media` block alongside the raw, provider-shaped
`formats` list it was derived from. `media` maps that list onto the provider-neutral
vocabulary vendored in `vocab/media-taxonomy.json` -- one canonical family, medium,
and set of attributes per physical or digital unit the release ships on -- so every
consumer reads one shape instead of re-deriving it from Discogs' free-text `formats`
independently. See [ADR 0007, "Canonical media taxonomy and media-neutral product
core"](https://github.com/groovemap-music/design/blob/main/docs/adr/0007-canonical-media-taxonomy.md)
for the rationale, and `src/discogs/media.rs` for the mapper that produces it.

`media` is **additive within v1**: existing fields and the event schema are unchanged,
and the field is optional for a consumer to read. `fixture_payloads.releases` in
`definitions/discogs.json` carries a representative `formats` payload and the exact
`media` block the mapper produces for it, so `just contract` regenerates a fixture that
documents the shape and `just contract-check` guards it from drifting out of date.

## The `identifiers` and `companies` fields

Every `releases` event carries an `identifiers` block and a `companies` block, computed at
the normalization boundary before the content hash from the release's own identifier, label,
and company lists. `identifiers` maps each raw Discogs identifier type onto the closed
vocabulary vendored in `vocab/identifier-types.json`, lifts a `catalog_number` entry from each
label entry's catalogue number, and derives the `barcode`, `catalog_number`, and `matrix`
aliases the release mints. `companies` maps each raw `entity_type_name` onto the role
categories vendored in `vocab/company-roles.json`, keeping the raw role verbatim beside the
category. See [ADR 0011, "Catalog identifiers, manufacturing credits, and release
country"](https://github.com/groovemap-music/design/blob/main/docs/adr/0011-catalog-identifiers-and-manufacturing-credits.md)
for the rationale, and `src/discogs/identifiers.rs` and `src/discogs/companies.rs` for the
mappers that produce them.

Each block takes the key its raw list held -- the field name ADR 0011 gives the event, and the
path the persistence contract indexes. Nothing is lost: the value as received, the raw type
string, and the raw role string all survive inside the block, which is the provenance record.
`labels` is read for the catalogue numbers and left exactly as it was.

Both are **additive within v1**: existing fields and the event schema are unchanged, and
either field is optional for a consumer to read. `fixture_payloads.releases` in
`definitions/discogs.json` carries the exact blocks the mappers produce for a representative
release, so `just contract` regenerates a fixture that documents the shape and
`tests/contract_identifiers_companies_fixture_test.rs` replays each block through its mapper
and fails the moment the fixture and the mapper disagree.

## Vendored vocabularies

`vocab/` holds the vocabularies this producer maps against, plus the identifier schemas
vendored beside them. None of them is generated. Each is owned by the `design` repository
and vendored here verbatim, byte for byte:

| Vendored file | Design path | Record |
| --- | --- | --- |
| `vocab/media-taxonomy.json` | `taxonomy/media/v1/media-taxonomy.json` | ADR 0007 |
| `vocab/identifier-types.json` | `taxonomy/identifiers/v1/identifier-types.json` | ADR 0011 |
| `vocab/identifier-types.schema.json` | `taxonomy/identifiers/v1/identifier-types.schema.json` | ADR 0011 |
| `vocab/identifier-block.schema.json` | `taxonomy/identifiers/v1/identifier-block.schema.json` | ADR 0011 |
| `vocab/company-roles.json` | `taxonomy/company-roles/v1/company-roles.json` | ADR 0011 |

`vocab/source.json` beside them records, for each copy, the design commit and the
SHA-256 digest it was vendored from:

```json
{
  "vocabularies": [
    {
      "file": "<vendored file name>",
      "source": "design",
      "path": "<design-repo-relative path>",
      "commit": "<40-char design repo commit sha>",
      "sha256": "<sha256 of the vendored file>"
    }
  ]
}
```

`just contract-check` fails if a recorded vocabulary is missing, if its digest no longer
matches its record, or if `vocab/` holds a vocabulary file no record names -- an
unrecorded copy would otherwise be compiled into a mapper unverified. `just contract`
never writes or rewrites either the vocabularies or `source.json`; all of them are edited
only by hand, as part of a deliberate re-vendor.

### Updating a vendored copy

1. In the design repository, pick the reviewed commit that should become the new source
   and confirm the vocabulary file's digest:

   ```bash
   git -C <path-to-design-repo> rev-parse <commit>
   shasum -a 256 <path-to-design-repo>/taxonomy/media/v1/media-taxonomy.json
   ```

2. Copy the file byte for byte into this repository:

   ```bash
   cp <path-to-design-repo>/taxonomy/media/v1/media-taxonomy.json \
      contracts/catalog-events/vocab/media-taxonomy.json
   ```

3. Update that file's entry in `vocab/source.json` with the new commit sha (full 40
   characters) and digest.
4. Run `just check` (or at least `just contract-check`) to confirm the vendored copy and
   the source record agree.

`source.json` also pins the media contract digest under `contracts`: the SHA-256 of design's
`taxonomy/media/v1/contract.sha256`, which is vendored at
`src/discogs/tests/fixtures/media/contract.sha256`. The media tests check that digest, and that
the vendored fixtures are exactly the ones the manifest lists, with the listed bytes. Re-vendor
the manifest, the fixtures and the pin together; no test counts the fixtures.

Never write an absolute host path into `source.json` or any tracked file -- only the
commit sha, the design-repo-relative path, and the digest.
