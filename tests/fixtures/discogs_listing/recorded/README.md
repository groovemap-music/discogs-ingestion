# Recorded copies of the Discogs dump listing

Captured on **2026-12-27** from https://data.discogs.com/ with the operator's approval: one
request per file, a plain `curl` with a generic User-Agent (no name, email or project contact),
HTTP 200 each time.

| file | request |
| --- | --- |
| `index.html` | `GET /` |
| `year_2026.html` | `GET /?prefix=data%2F2026%2F` |
| `CHECKSUM_20261201.txt` | `GET /?download=data%2F2026%2Fdiscogs_20261201_CHECKSUM.txt` |

What was cut: the Cloudflare bot-challenge `<script>` that the site appends to each HTML page
(it holds a per-request ray id and token). The response headers were not kept either: they
carry a `set-cookie` (`__cf_bm`) and a ray id. Nothing else was changed. The pages hold no
session ids, cookies, tokens or personal data; the listing is public CC0 data.

The real markup differs from the reconstructed fixtures one level up: a text `<pre>` listing
(date, size, then the link), a `../` parent link, and the CHECKSUM file named
`discogs_<date>_CHECKSUM.txt`. The parser's regexes matched it unchanged, so no parser change
was needed. The 2025 year page was not captured; the downloader test uses the reconstructed
`../year_2025_complete.html` for it.

Tests (`tests/downloader_test.rs`) serve these files from a local mock server. Nothing in
`just check` or CI contacts the site. To refresh them, ask the operator first.
