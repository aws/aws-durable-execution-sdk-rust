# Scorecard workflow configuration

This document explains `.github/workflows/scorecard.yml`, the OpenSSF
Scorecard supply-chain security workflow for this repository.

## What it does

The workflow runs the [OpenSSF Scorecard](https://github.com/ossf/scorecard)
analysis against this repository and publishes the results so that consumers
can see a public score and badge. It mirrors the workflow already used by the
sibling JavaScript SDK (`aws/aws-durable-execution-sdk-js`, see
`.github/workflows/scorecard.yml` there and `aws/aws-durable-execution-sdk-js#360`).

## Triggers

| Trigger | Purpose |
| --- | --- |
| `push` to `main` | Keeps the score current on every change to the default branch. |
| `schedule` (`40 10 * * 4`, Thursdays 10:40 UTC) | Guarantees the `Maintained` check is re-evaluated even when the repository is quiet. |
| `branch_protection_rule` | Re-runs the `Branch-Protection` check whenever branch protection settings change. Only the default branch is supported by Scorecard for that check. |

The job additionally guards with
`if: github.event.repository.default_branch == github.ref_name || github.event_name == 'pull_request'`
so that `publish_results` (which only works from the default branch) never
runs on a stray branch.

## Permissions

- Workflow default: `permissions: read-all` (least privilege at the workflow level).
- Job-level grants, and only these:
  - `security-events: write` — upload the SARIF results to the code scanning dashboard.
  - `id-token: write` — publish results to the OpenSSF API and enable the badge.

No `contents: write` or `actions: read` permissions are granted; those are only
needed for private repositories and are left commented in the workflow for
reference.

## Steps

1. **Checkout code** — `actions/checkout` pinned to a full commit SHA with
   `persist-credentials: false` so the workspace token is not persisted to disk.
2. **Run analysis** — `ossf/scorecard-action` pinned to a full commit SHA.
   Writes `results.sarif` (`results_format: sarif`) and sets
   `publish_results: true` so the score is published to the OpenSSF REST API
   (required for the badge; ignored for private repositories).
3. **Upload artifact** — uploads `results.sarif` to the Actions tab with a
   5-day retention for debugging.
4. **Upload to code-scanning** — `github/codeql-action/upload-sarif` pinned to
   a full commit SHA so findings appear in the repository's code scanning
   dashboard.

## Action pinning

Every `uses:` reference is pinned to a full 40-character commit SHA with a
trailing version comment (for example `actions/checkout@3d3c42e… # v7.0.1`).
Dependabot keeps these pins current; the same pinned SHAs as the JS SDK
workflow are used here.

| Action | Pin |
| --- | --- |
| `actions/checkout` | `3d3c42e5aac5ba805825da76410c181273ba90b1` (v7.0.1) |
| `ossf/scorecard-action` | `23f22cd43608bae7a1f1fa2603d7314dee9538a5` (v2.6.0) |
| `actions/upload-artifact` | `cf430e030ddbb5b0abf93d22962f4752f3646cd9` (v7.0.2) |
| `github/codeql-action/upload-sarif` | `915412ff23e8b7659517e607487dbeae018f2934` (v4.39.5) |

## After the first run

1. Open the **Security** tab → **Code scanning** and review the alerts the
   first Scorecard run creates; fix or dismiss each one with a reason.
2. Verify the badge renders (it only appears after results are published from
   the default branch).
3. Optionally adjust the schedule; weekly cadence is the Scorecard
   recommendation for the `Maintained` check.

## Optional repository settings

- For a stricter `Branch-Protection` score on a public repository, add a
  read-only `repo_token` PAT (`secrets.SCORECARD_TOKEN`) as documented in
  `ossf/scorecard-action`; the commented line in the workflow shows where.
- `file_mode` can be uncommented if a `.gitattributes` with `export-ignore`
  rules is ever added.