# State-marker system

State markers persist download and processing status for each source version. They let
a restarted process skip completed files, re-run incomplete work, report durable
progress, and avoid treating a previously completed version as new.

## Marker locations

For a Discogs version such as `20260101`, the marker is
`{DISCOGS_ROOT}/.extraction_status_20260101.json`. `DISCOGS_ROOT` defaults to
`/discogs-data`.

Markers contain four sections: `download_phase`, `processing_phase`,
`publishing_phase`, and `summary`. Phase statuses are `pending`, `in_progress`,
`completed`, or `failed`.

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> InProgress: phase starts
    InProgress --> Completed: all required work succeeds
    InProgress --> Failed: phase error
    Failed --> InProgress: restart continues unfinished files
    Completed --> InProgress: verified source bytes changed
```

## Restart decisions

On startup the source loop chooses one of these actions:

| Action | Trigger | Behavior |
| --- | --- | --- |
| Fresh run | Forced run, no marker, or an unreadable marker | Build a fresh marker and process every file. |
| Reprocess | An interrupted or failed Discogs download before any file completed | Replace the loaded marker and process every file. |
| Continue | Processing is pending, in progress, or failed; or a Discogs download was interrupted after some files completed | Skip completed files and process every other file from its beginning. |
| Skip | The version summary is completed, and every file of the version's listing has a completed entry (compared by file name, not listing key) | Download, hash and publish nothing; wait for the next check or trigger. Only the version's `CHECKSUM` is fetched: a file whose published checksum differs from its `source_checksum` was re-uploaded, so the version reopens and that file alone is processed again. |

Resume is file-granular. Periodic counts are operational checkpoints, not parser offsets;
an `in_progress` file is republished from record one. See [Periodic state-marker
checkpoints](state-marker-periodic-updates.md).

A check never processes a version older than the newest one `DISCOGS_ROOT` ever started,
recorded in `.discogs_high_water.json` and derived from the marker names on disk, whatever
the markers say or whether retention deleted them. See [Never an older
dump](extraction.md#never-an-older-dump).

## Source-byte provenance

For Discogs, the marker links a completed processing result to the verified bytes that
produced it:

- `download_phase.downloads_by_file[file].checksum` identifies the file currently on
  disk.
- `processing_phase.progress_by_file[file].source_checksum` identifies the bytes used
  by that processing attempt.

If a later download verifies different bytes for the same filename, the completed
processing entry is removed, its counters are subtracted, and the file is re-queued.
Identical bytes do not force a reparse. Older markers with unknown provenance remain
loadable and are not invalidated speculatively.

## Durable writes

Marker saves use a temporary sibling file, synchronize its contents, atomically rename
it, and then synchronize the parent directory. A reader therefore never observes a
partially written JSON document, and completed phase transitions survive ordinary
process crashes and power-loss ordering hazards supported by the filesystem.

If a marker cannot be read or parsed, the loader logs a warning and returns no marker;
the source loop then starts from a fresh state. Marker files contain operational state,
not configuration, and must stay in mounted data roots rather than Git.

## Completion signals

A file is marked complete only after its `file_complete` event is accepted by the
broker. An extraction is marked complete only after every file succeeds and the
`extraction_complete` event is accepted. This ordering prevents a restart from skipping
a completion signal that was never delivered.

## Malformed records

When a file's parse finishes, `processing_phase.progress_by_file[file]` records
`malformed_records` (records dropped for an XML error, not included in
`records_extracted`) and `first_malformed_positions` (the decompressed byte positions of
the first five), and `processing_phase.malformed_records` holds the sum over all files.
They are recorded whether or not the file completes. A file with more than
`DISCOGS_MAX_MALFORMED_RECORDS` (default 0) is refused (status `failed`) and adds the reason to
`processing_phase.errors`. Markers written before these fields existed load with them as
0. See [Malformed records](extraction.md#malformed-records).

The same entry records `empty_records`, `records_without_id` (both dropped, not counted as
malformed) and `records_with_replaced_bytes` (published with U+FFFD). See
[Empty records, records without an id, and replaced bytes](extraction.md#empty-records-records-without-an-id-and-replaced-bytes).

## File checks

`processing_phase.file_checks[file]` records the last check of each file, made before any of
it is published: `checksum` (the verified SHA-256 of the bytes checked), `parser_version`
(the release that checked them), `checked_at`, and either `counts` (records, malformed,
empty, without an id, with replaced bytes) or `defect` (why the bytes could not be read to
the end). It is reused while the file's checksum and the release are unchanged, so a refused
file is not read again and a passed one is not checked twice; a refused file shows as
`failed` in `progress_by_file`. A triggered run forgets every check. A forced reprocess
starts a new marker without them. Markers written before this field existed load with none.
See [Checked before publishing](extraction.md#checked-before-publishing).
