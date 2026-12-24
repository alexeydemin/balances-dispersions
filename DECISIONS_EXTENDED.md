# Decisions: secondary trade-offs

Places where a more complex option was proposed, what we chose, and what our choice costs. The main decisions are in [DECISIONS.md](DECISIONS.md); this file does not repeat them.

## Design

**A single writer in memory → a lock on the balance row of each company.** The first design had one writer task for all companies: balances in memory, commands over channels, a batch commit every few milliseconds, the state loaded at start, and only one instance (a standby took over with a leader lock). We dropped it. The producer sends only one request per company at a time, so the writer never merged requests of a hot company: the list in one request already does that, and PostgreSQL merges commits of different companies by itself. Two writer instances would also each approve a `devolucion` from their own copy of a balance. Now every request is one DB transaction under the lock of the company's balance row, and any number of instances can run with no leader.
Cost: a hot company is fast only if the producer sends big lists. Every request pays for the locks of its companies and its own queries to the database.

**A stored "day closed" state → the payout day from the clock.** The first design closed the day for all companies with a separate step. A crash right after that step lost the payouts of the day, so it needed a `closed_days` table and a rule to redo closed days at start. Now nothing is stored: P (the next payout day) comes from the clock, and a dispersion is due when its `fecha` is before P.
Cost: the result depends on correct clocks (see the next item). A payout leaves between 01:00 and 01:01, plus the time of the pass.

**A day that is already sent, at intake: skip to the next day → fail with `500`.** Intake used to look for a sent dispersion of the day and move the transaction to the next day. That was one more query on every request, for a case that only happens if a clock goes back or two instances disagree around 01:00. Now the update of the dispersion needs `estado = proyectada`. If it is not, the request fails with `500` and nothing is applied. The producer sends it again, and it applies once P has moved on.
Cost: in that rare case the requests of the company fail, maybe several times, until P moves on, and its flow stops for that time.

## Failed payouts

**Move a failed payout into the next dispersion → send it again on its own.** The first design moved the transactions of a failed payout into the next dispersion. Then the report of a later payout had to follow a chain (D3 → D2 → D1), or links had to be moved, and the report of a sent payout could change. Now a failed payout keeps its transactions and is sent again as a new attempt with a new key. Only dispersions that were never sent are absorbed, one level deep.
Cost: a company can get two payouts on one day. The retry is a second case in the rule that picks what to send.

**A balance check before every payout → only before a retry.** The first design did not pay if `saldo_total` would be below 0 after the payout (for example, a large `contracargo` already known for a later date). We dropped it. The spec does not ask for it, and it can delay all payouts of a company for many days for a debt that later money pays back anyway. Only the retry of a failed payout checks the balance (DECISIONS.md, "Payouts"), because its money may be spent since. A review proposed to pay a partly spent retry in parts. We said no: it needs absorbing a sent dispersion and nested reports, the chain from the item above.
Cost: today's available money is paid even if a large debt for a later date is already known. The balance goes below 0 and is paid back only from later sales. If the company stops selling, that money is lost. A partly spent retry waits for its full `monto`.

## Payout loop

**Two loops (send and check) → one loop.** A review proposed separate loops, so that a slow bank accounts API does not delay the checks of sent payouts. We kept one loop: each pass sends, then checks. The spec has no time limit for payouts.
Cost: if the bank accounts API hangs, a company takes about 15 s (3 tries of 5 s), 16 companies at a time: about 16 minutes for 1,000 companies. All that time no payout is checked, and the money of refused payouts comes back later. If `send` fails with a database error, `check` does not run in that pass.

**Alerts for stuck payouts → none in the service.** Reviews proposed an error when a payout stays `enviada` longer than N hours, and a manual recovery step in the README. Not done: alerts belong to monitoring built on the logs, not to the service. The only reaction in code is to stop the process on a panic of the loop (DECISIONS.md).
Cost: a payout whose `GET` keeps failing, or answers `en_proceso`, is asked every minute with no end. If the payments API does not store a refused `POST` (our assumption in DECISIONS.md), the same `POST` is sent every minute and the money stays out of the balance. Failures show only in `ultimo_error` and the log.

## API

**Overload protection (a deadline, bounded queues, `503`) → none.** Reviews proposed a server deadline of 900 ms, bounded queues and a `503` answer. Not done: the target load fits with a margin (DESIGN.md, section 7). A `503` answer of `POST /transactions` was removed from the contract because the service never sends it.
Cost: under overload a request waits up to 30 s for one of the 10 database connections, then gets `500`. Then the ≤ 1,000 ms answer for a `devolucion` is not kept. With other work on the same PostgreSQL, p99 went up to 2.6 s (DESIGN.md, 7.2).

**Resume of a CSV download → none.** The first design had a parameter (`?despues_de={transaction_id}`) to continue a broken download. The spec does not ask for it, so we removed it.
Cost: a broken download (about 133 MB for 2 million rows) starts again from the first row. A broken file is easy to see: it has no last chunk.

## More than the spec asks

**A real HTTP client, a fake API server and a load test → kept.** The spec says a trait with a fake for tests is enough to simulate the APIs, and that real load tests are not needed. A review proposed to delete `Http` (`src/clients.rs`), `src/bin/fake_apis.rs` and `examples/load.rs`. We kept them: with them, `docker compose` shows a real payout and a refused one from end to end, and the numbers in DESIGN.md 7.2 are measured, not guessed.
Cost: about 550 more lines to keep correct (the client about 130, the fake server 121, the load test 299), and the `reqwest` dependency, used only by this code.
