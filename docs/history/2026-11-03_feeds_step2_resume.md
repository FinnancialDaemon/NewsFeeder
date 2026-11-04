# 2026-11-03 - feeds steps 1-2 done: resume point

Docs-only session; facts checked against `git diff` and the code. Full suite reported by the build session: 5291 passed, 12 skipped (not re-run here; run `bin/trading test` first).

## Where we are
- **Feeds step 1 (news store, crawler, rule-based tags, read-only REST `/v1/news*`, `bin/trading feeds ...`, daemon)**: committed (580825a, fixes and `design_docs/feeds_api.md` in 7e104fa). Details: `summaries/2026-11-03_feeds_step1.md`.
- **Feeds step 2 (`news.db` in the encrypted Drive snapshot)**: built, **uncommitted**. Modified: `store/backup.py`, `sync/{snapshot,transport,retention,localstate,service}.py`, `platform/defaults.py`, tests (`tests/unit/sync/test_retention.py`, `test_sync_cli.py`, `tests/functional/sync/test_sync_functional.py`), new `tests/unit/sync/test_news_sync.py`, plus docs (`components.md` 12.8 and 12.11, `feeds.md`, `feeds_api.md`, `AGENTS.md`/`CLAUDE.md`, the step 1 summary, this file).

## What step 2 built (decisions)
- `news.db` is copied with the SQLite backup API (`store/backup.snapshot_news`), no ledger lock; the feeds daemon keeps writing (WAL gives one consistent view).
- Own sealed object `snapshots/<ledger-stem>.news.snap` (own HKDF subkey kind `news`, own name binding), not folded into the ledger snapshot.
- Manifest gets an **optional** `news` entry (own generation, object name, sha256, size, layout version, time). Backward compatible: a manifest without it is the older form and still restores, leaving the local `news.db` alone.
- **Skipped when `news.db` is missing** (feeds never ran). A **corrupt or uncopyable `news.db` does not block the ledger push**: the push succeeds, a LOW `sync_alert` and a warning say news was not included.
- Upload order: news object, ledger snapshot, dated manifest, pointer. Outbox, `conflicts/` and retention carry and prune the news object with its ledger snapshot. Change detection (`snapshot_stamp`) includes `news.db` (main file + WAL), so a news-only change triggers a push.
- Restore (`pull`) downloads and verifies **both** (size, sha256, decryption, `PRAGMA integrity_check`, expected tables, readable FTS) **before installing either**; news goes in first, the old file is kept as `news.db.prev`. `pull` refuses while any daemon runs, `feeds` included.
- `sync status` prints a `news.db` line: local size, sealed size and generation on Drive, warning above `sync.news_warn_bytes`.
- `sync.news_warn_bytes`: example seed 500 MB in `ledger.db` (labelled example, not a recommendation, user-owned; unset = no warning). Mechanism vs politics respected.

## Tests
New `tests/unit/sync/test_news_sync.py` plus additions in `test_sync_cli.py`, `test_retention.py` and the functional sync test (push, wipe, pull round trip). Suite: 5291 passed, 12 skipped.

## Not verified
- Real Drive and real rclone (rclone not installed on this Mac); only the local-directory remote was exercised.
- Every push uploads the whole `news.db` (no incremental), so the 15-minute loop re-uploads it while the crawler adds items. The Parquet archive is the planned way to keep it small.
- Older code rejects newer manifests by design (strict unknown-field check): update every machine before syncing between them.
- Fed, Treasury and Yahoo URLs and the Finnhub response shape: from memory, fixtures only.
- SEC 10 req/s pacing implemented, not measured; EDGAR gave no 304 on conditional GET and returned 10 entries when 15 were requested.
- Research token end to end (mint, call `/v1/news`, `desk` gets 403): not tested.

## Ordered remaining plan
1. Live checks of the other sources (Fed, Treasury, Yahoo, Finnhub, company IR RSS): fix URLs and parsers from real responses.
2. Research token end-to-end test.
3. Step 3: intraday bars (1m-1h) from IBKR through the existing adapter (paper data delayed-only, pacing limits).
4. Step 4: Reader (pluggable backend, quarantine, hand-labelled quality gate) and `facts`, then the facts-only view for `read` tokens.
5. Step 5: `mcp` tools `get_news` / `search_news` and the per-ticker research skill (scope `read:untrusted`); decide the relation to the engine stub `/v1/news-facts`.
6. Parquet archive and retention (1 year, setting in `ledger.db`).
7. CLI to set the Finnhub key.
8. Older pending items: installer/wizard, graphs (see `summaries/2026-11-03_session_end.md`, `2026-11-03_resume_plan.md`).
9. Real Drive/rclone round trip (B4 and this step) when rclone is available.

Commit step 2 first if the user agrees (nothing is committed by this session).

## Next-session prompt
```
Read CLAUDE.md, then the latest file in summaries/ (summaries/2026-11-03_feeds_step2_resume.md), then design_docs/feeds.md and design_docs/feeds_api.md. Run bin/trading test first and check git status (feeds step 2 may still be uncommitted). Then ask me which item of the ordered plan to take first, and use subagents for research or build work where it helps. Keep to the project rules: mechanism vs politics, state in ledger.db, tests with every change, no commits unless I ask.
```
