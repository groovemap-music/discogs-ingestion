# Discogs listing page fixtures: RECONSTRUCTED, not recorded

These HTML files are NOT captured copies of https://data.discogs.com/. No recorded copy of the
real listing exists in this repository, its history, or the sibling GrooveMap repos
(searched 2026-12-24). They were reconstructed to reproduce only the link format that
`scrape_file_list_from_discogs` matches:

- year links: `href="?prefix=data%2F<YYYY>%2F"`
- file links: `?download=data%2F<YYYY>%2Fdiscogs_<YYYYMMDD>_<type>.<ext>`

The surrounding markup is invented. They prove the parser handles that link format, not that the
live page still uses it. A real capture (2026-12-27) is in `recorded/` (see its README); these
remain for the failure cases it cannot show, such as an incomplete month and changed markup.

- `index.html`: top-level page (year directories)
- `year_2026_complete.html`: newest month complete (4 data files + CHECKSUM), plus an older month
- `year_2026_newest_incomplete.html`: newest month missing `releases`, an older month complete
- `year_2026_markup_changed.html`: the file links changed shape, so nothing matches
- `year_2025_complete.html`: the year before, one complete month (December)
