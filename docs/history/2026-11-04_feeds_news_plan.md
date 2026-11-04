# 2026-11-04 - feeds: news beyond stocks, live source check, plan

## What was done
- Question: can the feeder tell us about bonds, funds and other instruments? Answer: it ingests any enabled RSS, but tagging is equity-only (cashtags, symbols, company names), funds/bonds have no feed of their own, and numbers (yields, NAVs) are a data-adapter job, not news.
- Probed 29 candidate feeds, then ran the 8 good ones through the real `HttpFetcher` + RSS adapter. All parse, all items have times. Added them to `EXAMPLE_SOURCES` and `EXAMPLE_ALLOWED_DOMAINS` in `src/trading/feeds/news_sources.py` (not enabled by default). Details and the failures (Treasury timeout, dead/blocked URLs) are in `design_docs/feeds.md`, section "Plan: news beyond stocks and ETFs".
- Reviewed FinDB, Fundus and finbert-lab (READMEs/files only, not run). None adopted as a base; ideas taken: `robots.txt` check, source self-test, per-source AI-training flag, language detection, FinBERT as a Reader backend, Fundus as optional full-text step.
- Pulled `0f730eb` (user's Reader design, agreed 2026-11-03, not built) and reconciled it with these ideas: **FinBERT is not a Reader backend** (it only scores sentiment) but a local sentiment scorer inside the Reader pipeline, built after the first Haiku gate run; `allows_ai_training` is enforced when queueing for a cloud backend; the gate set must include the new asset classes; topics and event types stay two distinct lists; extend rule-resolved feeds to `fed_monetary`/`ecb_press`; non-equity instruments get ticker NULL under validator 2. See "How the Reader design interacts with this plan" in `design_docs/feeds.md`.
- Decision: `feeds` goes to its own repo and package, staged (enforce the import boundary first, move later).

## Verified
- Existing news tests pass (28 in `test_news_sources.py` + `test_news_cli.py`). Live fetch of the 8 new feeds through our fetcher on 2026-11-04.

## Not verified
- Full suite not re-run this session. No new tests for the new example entries beyond the existing "adapters valid, none enabled" check.
- `treasury_press` still times out; `fed_press` had one unexplained 404. Content quality of `cnbc_bonds` (mostly equity movers) not judged beyond one headline.
- `check_symbol` handling of FX/crypto symbols (`EURUSD=X`, `BTC-USD`) not checked.
- FinBERT accuracy on bond/FX headlines is unknown; Fundus/FinDB/finbert-lab were not executed.

## Ordered plan (details in `design_docs/feeds.md`)
1. Topic tags: `item_topics` table, `news_topics` setting, `?topic=` API filter, `feeds topics ...` CLI, tests.
2. `robots.txt` check in `HttpFetcher` (+ setting, tests).
3. Per-source `allows_ai_training` flag and rule-based language detection.
4. `feeds sources check NAME` self-test.
5. Stage-1 package boundary: import rule in `test_import_rules.py`.
6. Then the Reader (sub-steps 4a-4e in `feeds.md`) with the macro event types, rule-resolved Fed/ECB, and training-flag enforcement; FinBERT scorer after the first gate run. Then the rest of the older feeds plan (`2026-11-03_feeds_step2_resume.md`): research token end to end, intraday bars, Reader (+ `finbert` backend, labelled quality gate), mcp tools and skill, Parquet archive, Finnhub key CLI.
7. Decide **before Reader 4b** where settings live (`ledger.db` or `news.db`). Stage 2: move `feeds` to its own repo (decide: settings location, whether prices stay in `trading`, sync of both DBs).

## Continuing on the MacBook Air
`git pull`, then create the venv with `./install.sh` (Python 3.12; the Mac had no `.venv` before), run `bin/trading test`. The network checks of the feeds were done from WSL; re-run `feeds sources check`-style probes there if a feed behaves differently (Treasury timed out here).

## Next-session prompt
```
Read CLAUDE.md, then the latest file in summaries/ (summaries/2026-11-04_feeds_news_plan.md), then the section "Plan: news beyond stocks and ETFs" in design_docs/feeds.md. Run bin/trading test first and check git status. Then start with item 1 (topic tags: item_topics table, news_topics setting in ledger.db, ?topic= filter, feeds topics CLI, tests), using subagents where it helps. Keep to the project rules: mechanism vs politics, state in ledger.db, tests with every change, no commits unless I ask.
```
