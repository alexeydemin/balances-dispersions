# Decisions

Decisions where the spec is not explicit, and why. The design itself (architecture, data model, flows, capacity) is in [DESIGN.md](DESIGN.md). Secondary trade-offs, with the options we did not take: [DECISIONS_EXTENDED.md](DECISIONS_EXTENDED.md).

## Transactions

**The producer calls HTTP, not a queue.** `POST /transactions` is synchronous, so a `devolucion` gets `aplicada` or `rechazada` in the answer, as the spec asks. A queue would need an extra reply channel for this, and it does not help a hot company: its order still needs one consumer. Details: DESIGN.md sections 2 and 6.

**One request carries a list of transactions.** With one transaction per request and about 10 ms per answer, one company can send only about 100 transactions per second, but during a peak one company can send thousands. A list of one item is still allowed.

**Order means arrival order inside one company.** Transactions of one company are decided one after another, under the lock of its balance row, in list order. Different companies do not wait for each other. The producer sends the next request of a company only after the answer to the previous one.

**The balance can become negative.** A `contracargo` always applies, as the spec says. A `devolucion` with a future `fecha_disponibilidad` can lead to it too: it is in a later dispersion, so the earlier money may be paid out first. We still pay by date, and the debt is taken from later payouts (see "Dispersions").

**`transaction_id` is the idempotency key.** A known id with the same data gets its first answer again, also a `rechazada`, and nothing changes. A known id with different data is a producer bug: `409`, because guessing which data is right could lose money. Same data means the same `company_id`, `tipo`, `monto`, `fecha_disponibilidad` and the same instant of `fecha_creacion` (stored with microseconds, as PostgreSQL keeps it; the offset may differ).

**One bad item rejects the whole request.** `400` or `409`, and nothing is applied. With a partial apply, the producer would have to find out which items to send again.

**`monto` in a request is a decimal string in pesos.** `"150"`, `"150.5"` or `"150.25"`: up to 2 decimals, above 0, no sign, at most 1,000,000,000.00 (a bigger one is an input error). A JSON number may already be rounded as a float by the sender. Inside the system money is integer centavos (`i64`), never floating point.

**`ultima_transaccion_id` and `actualizado_al`** change with every new transaction of the company, `aplicada` or `rechazada`. A retry of a known transaction does not change them.

## Balance

**`saldo_pendiente` is money with a future `fecha_disponibilidad`.** It is the signed sum of applied transactions with `fecha_disponibilidad` after today in Mexico City, so a future `devolucion` makes it smaller. `saldo_disponible = saldo_total − saldo_pendiente`. Sent and paid money is already out of `saldo_total`. "Today" is computed at read time: money becomes available at midnight without any job.

**A company exists after its first transaction.** There is no list of companies. `404 company_no_encontrada` means the company never sent a transaction.

## Dispersions

**The `fecha` of a dispersion is its payout day.** Each applied transaction goes to the dispersion of day `max(fecha_disponibilidad, P)`, where P is the next payout day: today before 01:00 Mexico City time, else tomorrow. So money that is already available goes to the next payout that is not sent yet, and a transaction never goes into a payout that may already be sent. `GET /companies/{company_id}/dispersions?fecha=` returns the dispersion of that payout day, in any `estado`: at most one, in a list as in the spec.

**A payout pays all available money that is not paid yet.** Due dispersions that were never sent (no bank account, or a total of 0 or less) are added to the newest due one. They get the new `estado` `absorbida` and the field `absorbida_por`. So no money is left behind, and the company gets one payout. The CSV report of the sent dispersion also has the rows of the absorbed ones.

**A total of 0 or less is not sent.** A due dispersion whose total, with the older due ones, is not above 0 waits. A later dispersion with more money takes it, so a debt is paid back from later money.

**Trade-off: one table for the day and its payment, not two.** The other option was a separate `transferencias` table: one row per payment, and each day links to the payment that paid it.

- What two tables give: the `monto` of a day does not change when it is sent, a report has only its own day, and every attempt can keep its own row.
- Why we kept one: in the spec a dispersion is both things, the sum of a day and what is sent (`estado`, `intentos` and `enviada_en` are its fields). With two tables, the dispersions answer and the report must join them again, and almost always it is one day and one payment.
- What it costs us: the extra `estado` `absorbida`, and the `monto` of the newest dispersion changes when it takes the older ones (up, or down if one of them is below 0). Its own sum is not lost: it is its `monto` minus theirs.

## Payouts

**A loop every minute, not a job at exactly 01:00.** After 01:00 the next pass sends what is due. A missed 01:00 (a restart, a deploy) or a crash needs nothing special: the next pass does the work. Several instances can run the loop at the same time: every change is a conditional update under the company lock, and the payment key prevents a second payment.

**A panic in the payout loop stops the process.** Without that, the HTTP API and `/health` would keep answering while no payouts are made. The process exits with an error, Docker starts it again (`restart: unless-stopped`), and the next pass goes on safely, because the attempts and their keys are stored.

**The payment key is `{dispersion_id}-{intentos}`.** Every attempt has its own key. A retry of the same attempt (after a timeout, or when `GET` answers `no_encontrado`) sends the same key and the same request, with the bank account stored at freeze, so it is never paid twice.

**Money goes back only when `GET /payouts/{key}` answers `error`.** Only `ok` and `error` are final answers. A timeout, a 5xx or an unknown `estado` says nothing: the payout may still be paid, so the money stays out of the balance until a final answer. An `error` from `POST` is checked with `GET` first. We assume that the payments API stores a refused `POST`, so `GET` then answers `error` too.

**A failed payout is sent again after the next 01:00.** Its money is back in the balance at once. After the next 01:00 it is sent again on its own (never absorbed), with a new key and the bank account of that moment, because the old account may be the reason of the failure. At most one new attempt per payout day. So a company can get two payouts on one day: the failed one and the new one.

**A failed payout is sent again only if the balance still has its money.** After the failure the money is in the balance, so a `devolucion` may spend it. Without a check, the retry would pay the same money a second time and take the balance below 0. So the retry needs its `monto` in both `saldo_total` and `saldo_disponible`. Both are checked because a future `devolucion` makes `saldo_disponible` bigger. If the money is not there, the retry waits for new sales. It is never paid in parts, so its CSV always matches its `monto`.

**No bank account means not sent.** If the bank accounts API answers `404`, or fails 3 times (5 s timeout each), the dispersion is not sent in this pass, the reason goes to `ultimo_error`, and no money is taken. The next pass tries again.

**`ultimo_error` has business reasons only:** no bank account, the bank accounts API failed, the `motivo` of a refused payout. Short failures of a sent payout, for example a `GET` timeout, go to the log only.

## CSV report

**One endpoint that streams.** `GET /dispersions/{dispersion_id}/report.csv` streams rows from a database cursor. A dispersion with millions of rows needs no pages and no stored files, and memory does not grow with the number of rows.

**The sum always equals the dispersion `monto`.** `monto` in the CSV has a sign: `cargo` is positive, `devolucion` and `contracargo` are negative. The dispersion row and its transactions are read in one `REPEATABLE READ` transaction, and the answer has the `monto` of that row in the header `x-dispersion-monto`. So the report of a `proyectada` dispersion is a snapshot that matches its header, also while new transactions arrive.

**`fecha_creacion` in the CSV keeps microseconds.** The report is the record of the transactions, so it shows the stored value exactly. JSON times have milliseconds, as in the spec examples.

## API formats

**All amounts in answers are pesos with exactly 2 decimals** (`8000.00`), as JSON numbers, written from centavos without floating point. The spec's balance example looks like centavos (`1250000`), but its other amounts are pesos, and the spec lets us choose: one unit everywhere is simpler.

**Times are Mexico City time with their offset** (`2026-12-01T14:32:10.123-06:00`).

**One error format:** `{"error": "<code>"}` and an HTTP status. `400` and `409` of `POST /transactions` also have `detalle`, a text that says which item is wrong. All codes are in the README.

## Implementation

**PostgreSQL is the only state.** No Kafka, no cache, nothing in memory: one commit stores the transactions, the balance and the projected dispersion together. Why: DESIGN.md sections 2 and 3.

**No foreign key from `transactions` to `balances`.** It made an insert of 500 rows 2× slower (measured), and inserts are the limit at 10× load. The balance row is created and locked before every insert anyway.

**An overflow of money panics.** `i64` centavos hold about 92 quadrillion pesos. Release builds keep `overflow-checks`, so an overflow panics and the DB transaction rolls back instead of storing a wrong value.

**External APIs over `http://` only.** The APIs are simulated in this project, and the image has no CA certificates. For real APIs: enable the `rustls` feature of `reqwest` and add `ca-certificates` to the image.

**Fake APIs for the demo.** `docker compose` starts a small fake bank accounts and payments server (`src/bin/fake_apis.rs`). Every company has a bank account, and every payout is paid, except for the company `cmp_error`: its payouts answer `error`, to show the money going back. The tests use in-process fakes (`clients::fake`) that can play every failure.

## Known limits

- Two companies that send the same two new `transaction_id`s at the same moment, in opposite order, can deadlock. PostgreSQL stops one request with `500`, and its retry gets `409`.
- Every CSV download holds one connection of its own pool of 3 until it ends. A fourth parallel download waits up to 30 s for a free connection, then gets `500`.
- Old data is never archived, and PostgreSQL is one server without a replica. Both are needed in production and are out of scope.
