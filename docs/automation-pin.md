# Shared-workflow pin

`.github/workflows/ci.yml` and `release.yml` call reusable workflows in
`groovemap-music/automation`. Each call is pinned to a full commit SHA with the release it
claims in a trailing comment, exactly:

```yaml
uses: groovemap-music/automation/.github/workflows/reusable-ci.yml@<40 lowercase hex> # vX.Y.Z
```

Dependabot moves the SHA (and should keep the comment). Nothing in this repository hardcodes a
particular SHA; checks validate the shape above.

## What proves the comment is true

`scripts/verify_automation_pin.py` asks that repository's own refs what the tag peels to
(`git ls-remote https://github.com/groovemap-music/automation.git refs/tags/vX.Y.Z
refs/tags/vX.Y.Z^{}`; the `^{}` line for an annotated tag, the direct line for a lightweight
one) and requires it to equal the pinned SHA. It never resolves the SHA itself, which would
also resolve fork commits. A missing tag fails.

Parsing fails closed. A line naming `groovemap-music/automation` in any case must be exactly the
shape above, and workflows may not contain backslashes, carriage returns, tab indentation,
non-ASCII or control characters, YAML directives, or quoted, flow-style, anchored or aliased
`uses:`.

- **Locally:** `just hygiene --fetch` (run by `just setup`) verifies the pin, then fetches that
  verified SHA. `just check` stays offline; the verifier's tests run on recorded `ls-remote`
  output.
- **In CI:** the caller-owned `Automation pin` job in `ci.yml` runs the verifier on every pin in
  `.github/workflows/`. It has `contents: read`, no secrets, a SHA-pinned checkout without
  persisted credentials, and the runner's own `python3`. It sits beside the reusable job, not
  inside it, so the shared code cannot vouch for itself.

## Required check (operator action)

`Automation pin` must be a required status check in the repository ruleset for `main`. A
repository file cannot enforce this; the operator adds it in the ruleset settings.

`CODEOWNERS` covers `.github/workflows/` and `scripts/verify_automation_pin.py`.
