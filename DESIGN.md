# Design: balances and dispersions

Status: **draft** (task 0). Section 7 has the results of a load test on a laptop (task 9).

## 1. Requirements in short

| What | Target |
|---|---|
| Transactions | 1,000/s average, 5,000/s peak, 1,000 companies; 5% of companies send 95% of the volume |
| Balance visible after a transaction | p95 < 100 ms, p99 < 500 ms |
| Projected dispersion updated | p99 < 1,000 ms |
| Answer for a `devolucion` | synchronous, ≤ 1,000 ms |
| Payouts | every day at 01:00 `America/Mexico_City` |
| Money | never lost and never paid twice, also after crashes and retries |

## 2. Architecture

One stateless Rust service and one PostgreSQL database. No message broker and no cache. The service can run as one or more instances.

```mermaid
flowchart LR
  P[Transaction producer] -- "POST /transactions (sync HTTP)" --> API
  subgraph SVC [Rust service, one or more instances]
    API[HTTP API - axum]
    L[Payout loop, every minute]
  end
  API -- "one DB transaction per request" --> DB[(PostgreSQL)]
  L -- "freeze, result, money back" --> DB
  L --> BA[Bank accounts API]
  L --> PA[Payments API]
```

**Main idea: every change of money is one PostgreSQL transaction that first locks the balance row of the company.**

- The transaction starts with `SELECT … FROM balances WHERE company_id = ANY($1) ORDER BY company_id FOR UPDATE`. Missing rows are created first, in the same order (`INSERT … ON CONFLICT DO NOTHING`). The fixed order prevents deadlocks when a request has several companies.
- Under the lock, the transactions of a company are decided one after another, in request order. A refund check reads the locked balance, so two refunds can never use the same money.
- The payout loop takes the same lock to freeze a dispersion or to give money back. A payout and a transaction of the same company never run at the same time.
- The API answers **only after the commit**. A `2xx` answer means the data is on disk.

Why this is enough, also for a hot company:

- The producer sends one request at a time per company (section 6), so the lock almost never waits.
- A hot company sends many transactions in one request. 5,000 transactions per second become a few dozen DB transactions per second, not 5,000.
- PostgreSQL already joins the commits of parallel transactions into one disk flush.
- There is no state in memory. Any instance can serve any request, and a restart loses nothing that was confirmed.

Reads (`balance`, `dispersions`, CSV report) go directly to PostgreSQL. They see a change as soon as it is committed.

**Style:** synchronous HTTP for transactions, plus a periodic loop for payouts.

Why no Kafka:

- A `devolucion` needs a synchronous answer. With Kafka we would have to build an extra request and reply flow.
- Kafka does not help with a hot company: order per company means one partition and one consumer.
- It is one more system to run and one more point of failure. The task asks for the simplest solution that meets the requirements.

Kafka makes sense later, if other systems want to read the stream of transactions.

## 3. Technology

| Part | Choice | Why |
|---|---|---|
| Runtime | Rust, tokio | Required. Async I/O for many HTTP calls at the same time |
| HTTP | axum | Standard tokio stack. Supports streaming responses for the CSV report |
| Database | PostgreSQL | ACID: one commit stores transactions, balance and dispersion together. Row locks give order per company. Unique keys give idempotency. Streams large results with a cursor |
| DB access | sqlx | Async, plain SQL |
| Time | chrono, chrono-tz | `America/Mexico_City` for 01:00 and for "today" |
| External APIs | Rust traits, HTTP clients, fakes for tests | The APIs are out of scope |

Money is always integer centavos (`i64`) inside the system. Never floating point.

## 4. Data model

```sql
transactions (
  transaction_id        text PRIMARY KEY,
  company_id            text        NOT NULL,
  seq                   bigint GENERATED ALWAYS AS IDENTITY, -- order inside a company (rows are inserted under its lock)
  tipo                  text        NOT NULL, -- cargo | devolucion | contracargo
  monto                 bigint      NOT NULL, -- centavos, always > 0
  estado                text        NOT NULL, -- aplicada | rechazada
  fecha_creacion        timestamptz NOT NULL,
  fecha_disponibilidad  date        NOT NULL,
  fecha_dispersion      date                  -- payout day of this row; NULL if rechazada
);
-- index (company_id, fecha_dispersion, seq): CSV report

balances (
  company_id            text PRIMARY KEY,
  saldo_total           bigint NOT NULL,      -- applied transactions minus sent or paid dispersions
  ultima_transaccion_id text,
  actualizado_al        timestamptz
);

availability_totals (                         -- for saldo_pendiente
  company_id            text,
  fecha_disponibilidad  date,
  monto                 bigint NOT NULL,      -- signed sum, centavos
  PRIMARY KEY (company_id, fecha_disponibilidad)
);

dispersions (
  dispersion_id   text PRIMARY KEY,
  company_id      text   NOT NULL,
  fecha           date   NOT NULL,            -- payout day
  monto           bigint NOT NULL,            -- signed sum, centavos
  transacciones   bigint NOT NULL,
  estado          text   NOT NULL,            -- proyectada | enviada | pagada | fallida | absorbida
  absorbida_por   text,                       -- the sent dispersion that took this never-sent one
  intentos        int    NOT NULL DEFAULT 0,  -- attempt number; payment key = {dispersion_id}-{intentos}
  cuenta_bancaria jsonb,                      -- bank account stored at freeze, used by every retry
  payout_id       text,
  ultimo_error    text,
  creada_en timestamptz, enviada_en timestamptz, resuelta_en timestamptz,
  UNIQUE (company_id, fecha)
);
```

**Balance fields:**

- `saldo_total` is stored.
- `saldo_pendiente` = sum of `availability_totals` where `fecha_disponibilidad > today`. Future money is never in a sent dispersion, so there is nothing to subtract.
- `saldo_disponible` = `saldo_total − saldo_pendiente`.

"Today" is computed at read time. Money moves from pending to available at midnight without any job.

**Each transaction gets its dispersion when it is written:**

`fecha_dispersion = max(fecha_disponibilidad, P)`, where P is the next payout day: today before 01:00 Mexico City time, else tomorrow. If the dispersion of that day is no longer `proyectada` (possible only if the clock went back), the next day is used.

A dispersion is due when its `fecha < P`. So a transaction never goes into a dispersion that may already be sent.

Money that is already available goes to the next payout that is not sent yet. A transaction that comes late goes to the next payout without any extra logic. In the same commit, the amount is added to that dispersion row (`estado = proyectada`). This row is the projected dispersion, so it has the same delay as the balance.

We set `fecha_dispersion` on insert, so payouts never need a mass `UPDATE` of millions of rows at night.

## 5. Flows

### 5.1 Transaction

1. The producer sends `POST /transactions` with a list of one or more transactions.
2. The API checks the format of the whole list. If one item is invalid: `400` for the whole request, nothing is applied.
3. In one DB transaction: create and lock the balance rows of the companies in the list, and read the `transaction_id`s that already exist (one query). A known id with the same data gets its first answer again. A known id with different data, also inside the same list: `409` for the whole request, nothing is applied.
4. New transactions are decided in list order:
   - `cargo`: `saldo_total += monto`
   - `contracargo`: `saldo_total −= monto`, always
   - `devolucion`: `saldo_total −= monto` only if `saldo_total − monto ≥ 0`, else `rechazada`
5. Insert the rows, update the balance, dispersion totals and availability totals, commit, then answer one result per item.

### 5.2 Payouts

One loop runs every minute and handles up to 16 companies at the same time. Several instances may run it at the same time: every change is a conditional update under the company lock, and the payment key prevents a second payment. A missed 01:00 or a crash needs no special case: the next round does the work.

```mermaid
stateDiagram-v2
  [*] --> proyectada
  proyectada --> proyectada: not sent in this round, reason in ultimo_error
  proyectada --> absorbida: taken by a newer due dispersion that is sent
  proyectada --> enviada: freeze, money taken from balance
  enviada --> enviada: no final answer yet, ask again next round
  enviada --> pagada: estado ok
  enviada --> fallida: GET says error, money back to balance
  fallida --> enviada: after the next 1 AM, new attempt with a new key
```

Each round:

1. **Send.** For each company whose due `proyectada` dispersions add up to more than 0, or that has a `fallida` one whose last attempt (`enviada_en`) was before the last 01:00:
   1. Get the bank account (5 s timeout, 3 tries). If the answer is 404, or the API fails: not sent in this round, the reason goes to `ultimo_error`, no money is taken.
   2. Freeze, in one DB transaction under the company lock:
      - The newest due `proyectada` dispersion adds the `monto` of the older due ones. If the total is above 0: the older ones become `absorbida` (`absorbida_por` = this one), `saldo_total −= monto`, `estado = enviada`, `intentos += 1`, store the bank account, commit. If not: nothing changes, it waits for more money.
      - A `fallida` dispersion is sent again the same way with its own transactions. It is never absorbed.
   3. `POST /payouts` with the key `{dispersion_id}-{intentos}` and the stored request.
2. **Check.** For each `enviada` dispersion, `GET /payouts/{key}`:
   - `ok`: `pagada`.
   - `error`: `fallida`, the money goes back to `saldo_total`.
   - `no_encontrado`: `POST` again with the same key and the stored request.
   - `en_proceso`, or anything else: ask again in the next round.

The answer to a `POST` is used the same way, but an `error` from `POST` is checked with `GET` first. Money goes back only when `GET` answers `error`. Every result is applied in one DB transaction under the company lock, and only if the dispersion is still `enviada` with the same `intentos`. A late answer for an old attempt changes nothing.

Only a dispersion that was never sent can be absorbed, and only by the dispersion that is sent. This is one level only: a sent set of transactions never changes, and nothing is absorbed twice. The transaction rows do not change.

### 5.3 CSV report

`GET /dispersions/{dispersion_id}/report.csv`

- Columns: `transaction_id,tipo,monto,fecha_creacion,fecha_disponibilidad`. `monto` is in pesos with 2 decimals. `fecha_creacion` is in Mexico City time with its offset. A `transaction_id` with a comma, a quote or a line break is put in quotes (RFC 4180).
- It streams rows from a database cursor (chunked HTTP), 1,000 rows per `FETCH`. Nothing is loaded fully in memory: while it sent 2 million rows (133 MB), the service process stayed at about 10 MB.
- Rows: transactions with `fecha_dispersion` equal to the day of this dispersion, or to the day of a dispersion with `absorbida_por` = this one. Ordered by `(fecha_dispersion, seq)`. The days are passed as a list (`fecha_dispersion = ANY($2)`), so PostgreSQL reads the index in this order and does not sort. With a subquery instead of the list, it sorts all rows first.
- `monto` in the CSV has a sign: `cargo` is positive, `devolucion` and `contracargo` are negative.
- After the freeze, the set never changes, so the sum of `monto` always equals the dispersion `monto`. The dispersion row and the transaction rows are read in one `REPEATABLE READ, READ ONLY` transaction. The answer has the `monto` and `transacciones` of that row in the headers `x-dispersion-monto` and `x-dispersion-transacciones`. So for a `proyectada` dispersion the report is a snapshot, and its sum equals the header even if new transactions come during the download.
- Answers: `200` with the CSV. `404`: unknown `dispersion_id`. `500`: database error before the first byte. A database error later closes the connection without the last chunk, so a cut file never looks complete.
- A download holds one database connection until it ends.

### 5.4 Reads

`GET /companies/{company_id}/balance` and `GET /companies/{company_id}/dispersions?fecha=YYYY-MM-DD`, with the fields of the spec.

- Amounts are JSON numbers in pesos with exactly 2 decimals (`8000.00`), written from centavos without floating point. Times are Mexico City time with milliseconds (`2026-12-01T14:32:10.123-06:00`).
- The balance is one SQL statement (the balance row joined with its future availability totals), so both parts come from the same commit.
- `dispersions` returns the dispersion whose payout day is `fecha`, in any `estado`. There is at most one, but the answer is a list, as in the spec. Extra field `absorbida_por`: for `estado = absorbida`, the dispersion that took its money.
- Errors have the body `{"error": "<code>"}`:
  - `404 company_no_encontrada`: no balance row, so the company never sent a transaction.
  - `400 fecha_invalida`: `fecha` is missing or is not a `YYYY-MM-DD` date.
  - `500 error_interno`: the database failed.

## 6. Producer contract (short version)

- HTTP + JSON. `POST /transactions` takes a list of one or more transactions, in order.
- Each item is an object: `transaction_id` and `company_id` (strings of 1 to 255 bytes, no NUL), `tipo` (`cargo`, `devolucion` or `contracargo`), `monto` (a string, section 8), `fecha_creacion` (RFC 3339 with an offset; stored with microseconds), `fecha_disponibilidad` (`YYYY-MM-DD`).
- Answers:
  - `200` with one result per item, in the same order: `{"transaction_id": …, "estado": "aplicada"}` or `{"transaction_id": …, "estado": "rechazada", "motivo": "saldo_insuficiente"}`. A rejection is a business result, not an error.
  - `400`: an item is invalid. `409`: an item has a known `transaction_id` with different data. In both cases nothing is applied. Do not retry the same request.
  - `503`: overload, retry.
- A `200` answer means all items are stored and will not be lost.
- Retries: after a timeout, a connection error or a 5xx, send the same request again, with the same `transaction_id`s and a growing wait. We return the first answers again. Never make a new id for the same transaction.
- Order: we process the transactions of a company in the order they arrive. Do not send a new request for a company before you get the answer to the previous one. When a company sends a lot, put many transactions in one request.
- Why lists: one by one, with about 10 ms per answer, a company can send only about 100 transactions per second. The peak needs up to 5,000.

## 7. Capacity

### 7.1 Load test

`examples/load.rs` is a fake producer that follows the contract of section 6:

- 1,000 companies. 50 of them (5%) send 95% of the transactions, the other 950 send 5%.
- Each company sends one request at a time: all its transactions made since its last request, at most one request every 100 ms. So a hot company sends lists, and a quiet company sends one transaction at a time. A failed request is sent again with the same ids.
- In every 20 transactions: 18 `cargo`, 1 `devolucion`, 1 `contracargo`. `fecha_disponibilidad` is today, tomorrow or the day after.
- After each `200` it reads `GET /companies/{id}/balance` until `ultima_transaccion_id` is the last id of the list, and compares `saldo_total` with its own sum.
- The delay of a transaction is the time from sending its request until a balance read shows it. It is counted per transaction, not per request. The wait in the producer before the request (at most 100 ms here) is not part of it: the spec counts from the moment the transaction arrives. The projected dispersion changes in the same commit, so it has the same delay; it is not measured on its own.

```sh
docker compose up -d db
DATABASE_URL=postgres://app:app@localhost:5432/balances cargo run --release
cargo run --release --example load   # in a second terminal
```

Settings (env): `RATE` (default 5000 transactions/s), `SECS` (60), `HOT` (50 hot companies), `TICK_MS` (100), `URL` (`http://localhost:8080`). It prints the delays of the whole run and of each 10 seconds.

### 7.2 Machine

- MacBook Pro, Apple M4 Max (10 performance and 4 efficiency cores), 36 GB, internal SSD, macOS 27.
- PostgreSQL 18.7 in Docker Desktop (a Linux VM with 5 CPUs and 6.8 GB), default settings: `fsync` and `synchronous_commit` on, `shared_buffers` 128 MB.
- The service (`--release`, the default sqlx pool of 10 connections), the producer and PostgreSQL ran on the same laptop. The laptop was not idle: other work ran at the same time (load average 7 to 26 on 14 cores), and other test runs used the same PostgreSQL server.
- These are not production numbers. They show how far the design is from its limits on one laptop.

### 7.3 Results

Scenarios, 60 s each, about 300,000 transactions per run at the peak:

- **A**: peak 5,000/s, 50 hot companies (95/s each, lists of about 10).
- **B**: peak 5,000/s, the 95% in one company (4,750/s, lists of about 475, 10 requests/s).
- **C**: average 1,000/s, 50 hot companies.

Delay until the balance shows the transaction, in ms. All 60-second runs of 23.12.2026, in order (two shorter trial runs are left out):

| Run | Scenario | p50 | p95 | p99 | max | Longest `POST` answer | Note |
|---|---|---|---|---|---|---|---|
| 1 | A | 2.5 | 4.8 | 7.9 | 50.7 | 36 | |
| 2 | B | 7.6 | 11.6 | 22.3 | 50.4 | 50 | |
| 3 | C | 20.4 | 26.7 | 40.0 | 174.2 | 143 | |
| 4 | A | 3.2 | 13.4 | 114.9 | 308.6 | 203 | |
| 5 | A | 5.0 | **957.2** | **1,217.3** | 1,389.5 | 791 | no data per 10 s |
| 6 | A | 2.8 | 6.9 | 20.3 | 172.0 | 104 | |
| 7 | A | 2.9 | 5.2 | 11.2 | 121.9 | 78 | |
| 8 | B | 6.9 | 10.4 | 26.7 | 152.3 | 135 | |
| 9 | A | 2.9 | 56.4 | **583.1** | 962.5 | 833 | slow at 10–20 s and 50–60 s |
| 10 | C | 20.2 | 29.7 | 63.9 | 219.7 | 129 | |
| 11 | B | 22.7 | **478.6** | **2,609.9** | 4,464.0 | **2,862** | a stop of about 4 s at 20–40 s; only 4,596/s sent: about 24,000 transactions were still waiting in the producer at the end |
| 12 | A | 13.2 | **1,047.1** | **1,346.3** | 1,521.7 | 863 | load average 26; p50 778 ms in the first 10 s |
| 13 | A | 6.6 | **162.2** | 311.3 | 1,211.1 | **1,045** | other DB tests at 3–34 s; p99 14–17 ms at 40–60 s |
| 14 | A | 4.0 | 11.1 | 41.5 | 152.4 | 103 | code with T7 merged, no forced checkpoints |
| 15 | B | 7.1 | 10.3 | 23.7 | 109.7 | 102 | code with T7 merged, no forced checkpoints |

Targets: p95 < 100, p99 < 500, a `devolucion` answer ≤ 1,000. Bold: a target is missed. Runs 1–13 used the code of T1–T6 and T8; runs 14–15 also had T7 merged. The payout loop was off (no `BANK_ACCOUNTS_URL` and `PAYMENTS_URL`), but it would have nothing to do: in this test every `fecha_dispersion` is tomorrow or later, so no dispersion is due. In every run: 0 retries, 0 wrong `saldo_total`. In runs 4–15 the producer also counted the balance reads: always as many as the requests, so the first read after each `200` already showed the transaction.

What this shows:

- 10 of 15 runs meet all targets with a big margin: p95 ≤ 30 ms, p99 ≤ 115 ms, the longest `POST` answer 203 ms. One company with the whole peak (B) costs only a few ms more, because it sends bigger lists, not more requests.
- In 5 runs the targets are missed. The slow transactions come together, in one or two 10-second windows of a run, and then the run is fast again. The companies share no lock, but they share the pool of 10 DB connections: when PostgreSQL is slow, all requests wait for a connection. The delays here do not show which part of a request was slow.
- What we saw at the slow times, in 3 of the 5 runs. Other heavy work ran on the laptop (load average up to 26 on 14 cores). Other test runs used the same PostgreSQL server: each `#[sqlx::test]` creates and drops a database, and each drop forces a checkpoint that writes up to half of `shared_buffers` to disk at once. In run 13, 34 such checkpoints came in its first 35 seconds, and those are its slow seconds; after them p99 was 14–17 ms. In run 11 a normal checkpoint (WAL size) started at second 23, while the load average went up to 26. In runs 5 and 9 the PostgreSQL log shows nothing at those times, and we did not record the load of the laptop, so we do not know the reason.
- So we think that on this laptop p99 is set by pauses of PostgreSQL and of its VM, but the test does not prove it. In a fast run the service used about 0.1 CPU core and PostgreSQL about 0.25 (one sample, run 2). The first estimate expected this: p99 depends mostly on PostgreSQL disk pauses. For production, PostgreSQL needs its own server with a fast disk and no other work on it. Checkpoints must be spread over time (`checkpoint_completion_target`, a `max_wal_size` big enough for the peak, so that checkpoints come by time and not by WAL size). And p99 must be measured again on that server.
- The average load (C) is slower than the peak: p50 20 ms instead of 3 ms. Between requests the laptop and the VM are idle, and one request makes about 10 round trips to PostgreSQL. We think each round trip then waits for the VM to wake up. On the idle laptop one balance read took 3.5–5 ms, and 1.2–2 ms when sent back to back. Under load, curl read a balance in 0.6 ms (p50). It is still far below the targets.

### 7.4 Estimates

- Peak (scenario A): the 50 hot companies sent about 500 requests/s with about 10 transactions each, and the 950 others about 250 requests/s with one each. So about 750 DB transactions/s, with the default pool of 10 connections, at 2–3 ms each (p50). The first estimate assumed bigger lists (100–500) and about 300 DB transactions/s; smaller lists, sent more often, are still far from the limit.
- One company with the whole peak (scenario B): 10 requests/s with about 475 transactions each, 6–7 ms each (p50). In runs 2, 8 and 15 one request at a time carried the full 5,000/s. When the database is slow, the list grows: after the 4 s stop in run 11 the producer sent 66,500 transactions in the next 10 s, but at the end of the run about 24,000 were still not sent. So after such a stop the producer needs more than 20 s to catch up.
- Storage: about 300 bytes per transaction with indexes (984 MB for 3.4 M transactions in the test database). At 1,000/s that is about 86 M rows and 26 GB per day. Archiving old data is needed in production and is out of scope here.
- 10× load (50,000/s): more service instances cost nothing (no state). The limit is the PostgreSQL write speed: about 50,000 rows/s in multi-row inserts, close to what one server can do. A hot company with the whole load needs lists of about 500 per request. For more companies, the next step is to split companies by `hash(company_id)` across databases. This does not help one very hot company: for it, the limit is one database with bigger lists (or `COPY`).
- High availability: two or more instances behind a load balancer. There is no leader, because all coordination is in PostgreSQL. PostgreSQL is one server here; a replica is out of scope.

## 8. Open points (to move to DECISIONS.md)

- A payout pays all available money that is not paid yet, not only the transactions of one day. Older not-sent dispersions are added to the newest one. A failed one is sent again on its own after the next 01:00, so a company can get two payouts on the same day.
- A chargeback can make the balance negative. A refund with a future `fecha_disponibilidad` can too, after earlier money is paid. We still pay by date. The debt is taken from later dispersions.
- The `fecha` of a dispersion is the payout day, not the `fecha_disponibilidad` of each transaction.
- Payments API: only `estado: ok` or `estado: error` is a final answer; anything else means "unknown". Money goes back only when `GET /payouts/{key}` answers `error`. We assume that a `POST` answered with `error` is stored by the API, so `GET` then answers `error` too.
- Order means arrival order inside one company.
- Amounts in JSON: pesos. The producer sends `monto` as a decimal string with 0, 1 or 2 decimals, for example `"150"`, `"150.5"` or `"150.25"`, so no floating point is used.
