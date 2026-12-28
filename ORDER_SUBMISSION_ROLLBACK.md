# TOM order submission rollback / release notes — 2026-12-28

## Known good, before the speed change
- GitHub repository: adeyemiemmanuel10000-dotcom/btcusdt-order-manager
- Production branch: position-first-exit
- Exact previous commit: dde837c608e4884ad574b22c0a125cc18c7d51bc
- Untouched rollback branch: rollback-before-fast-submission-2026-12-28
- Previous successful Railway deployment: dc464594-d504-4775-bbe5-801e48c3f010
- The previous engine performs a fresh state snapshot before **each** order and places one order at a time, waiting for the response. Trade writes use a 0.52-second minimum interval; snapshots use 0.55 seconds; shared request spacing is 0.08 seconds. User measured 16–17 seconds for 30 orders. Basket exit uses the existing position-first cleanup. No automatic retries of ambiguous submissions.

## Faster staged engine
- Exness account quotas were read directly on both Demo and Live: 4 pending-order submissions/second (combined buy/sell), 2 snapshots/second, 4 closes/second, 4 cancellations/second, 15 total REST requests/second.
- 0.28-second minimum pending submission spacing, at most two in-flight requests. 30 order starts span at least 8.12 seconds, plus broker response latency. Stop on 429, unknown/systemic response, stale state, stop/cancel. No automatic retry.
- Independent paced snapshot monitor, existing basket checks and position-first cleanup unchanged; already in-flight requests must resolve or time out before cleanup. Pending fast requests use a 3-second socket timeout (not a guaranteed wall-clock deadline). Uncertain orders require reconciliation.
- Deploy fast mode on Demo first. Live defaults to the old sequential mode until actual Demo results are checked. Enable Live fast mode only after explicit approval and an idle maintenance window via TOM_LIVE_SUBMISSION_MODE=fast.
- The UI, schedule, order plan, lot sizing, existing markers and journal structure remain in place. Fast-path audit may contain NOT_SUBMITTED when the guard prevented an HTTP request.

## Restore
1. Confirm neither account has pending orders, positions, baskets, or active schedules. Never restart while a basket needs protection.
2. Set TOM_SUBMISSION_MODE=legacy on Railway (remove any per-account overrides or set both TOM_DEMO_SUBMISSION_MODE and TOM_LIVE_SUBMISSION_MODE to legacy). Apply deployment and verify. This selects the retained original sequential loops.
3. For an exact source rollback, revert the fast-submission release commit(s) on the production branch, or use the known-good Railway deployment / rollback branch above. Never reset a shared branch blindly. Verify the resulting deployed commit, the existing auth and both account pages.
4. Never re-send unknown orders automatically. Check Exness terminal and reconcile any recovery marker before starting another basket.

The 8-second target is an engineering target, not guaranteed execution or broker confirmation. Use Demo to measure acknowledged, rejected, uncertain, and actual pending order counts before opting Live in.

## Fast pending cancellation candidate — 2026-12-28
- Based on fddf9dae, the last successful production commit. Keep the existing
  0.28-second submission engine and all plan, schedule, lot-sizing and account
  guards unchanged.
- Demo cancellation defaults to fast. For Live cancellation, retain legacy
  until measured Demo validation; then set TOM_LIVE_CANCELLATION_MODE=fast
  during an idle maintenance window. To revert cancellation independently, set
  TOM_DEMO_CANCELLATION_MODE=legacy and TOM_LIVE_CANCELLATION_MODE=legacy.
- Only pending cancellation is paced at 0.28 seconds with at most two
  in-flight writes; active positions still close and settle first on a basket
  exit. The independent account monitor stops new cancels on stale/failing
  snapshots, unrelated instruments, uncertain writes, or newly detected
  positions during a basket exit. Already-started writes drain; no blind
  retries. Cancel-only continues to leave open positions intact, unless the
  pre-existing basket threshold escalates to a total exit.
- Status cards distinguish cancellation ACK count, time from first cancellation
  start to final response, and verified cleanup duration (including five
  quiet snapshots). A broker acceptance is not proof of cancellation.
- Local fake-broker timing at actual 0.28s pacing: thirty pending cancel ACKs
  in 8.244 seconds, zero remaining, 10.782 seconds through final verification.
  This is **simulated**, not measured against the Exness Demo or Live broker.
- Validate on Demo after confirming both accounts have no orders, positions,
  baskets, or active schedules. Actual trading operations must be initiated by
  the owner. Do not restart production while a basket needs protection.
