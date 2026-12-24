# Design: balances and dispersions

Status: **final**. The decisions where the spec is not explicit, and why: [DECISIONS.md](DECISIONS.md). How to run it, the demo and all error codes: [README.md](README.md).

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

One stateless Rust service and one PostgreSQL database. No message broker and no cache. We run one instance. More instances are also safe, because all state is in PostgreSQL (section 7.3).

```mermaid
flowchart LR
  P["Transaction producer"]
  R["API users"]
  subgraph SVC ["Rust service, 1 or more instances"]
    API["HTTP server (axum)"]
    L["Payout loop, every minute"]
  end
  DB[("PostgreSQL<br/>all state")]
  BA["Bank accounts API"]
  PA["Payments API"]

  P -- "POST /transactions<br/>answer after the commit" --> API
  R -- "GET balance, dispersions,<br/>CSV report" --> API
  API -- "POST: one commit,<br/>all or nothing<br/>GET: only reads" --> DB
  L -- "(1) get the bank account" --> BA
  L -- "(2) take the money<br/>(4) save the result,<br/>or give the money back" --> DB
  L -- "(3) send the money,<br/>ask for the result" --> PA
```

The numbers show the order of one payout. What happens when a step fails: section 5.2.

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
- It is one more system to run and one more point of failure. The spec asks for the simplest solution that meets the requirements.

Kafka makes sense later, if other systems want to read the stream of transactions.

## 3. Technology

| Part | Choice | Why |
|---|---|---|
| Runtime | Rust, tokio | Required. Async I/O for many HTTP calls at the same time |
| HTTP | axum | Standard tokio stack. Supports streaming responses for the CSV report |
| Database | PostgreSQL | ACID: one commit stores transactions, balance and dispersion together. Row locks give order per company. Unique keys give idempotency. Streams large results with a cursor |
| DB access | sqlx | Async, plain SQL |
| Time | chrono, chrono-tz | `America/Mexico_City` for 01:00 and for "today" |
| External APIs | Rust traits, HTTP clients, fakes for tests, a fake HTTP server for the demo | The APIs are out of scope |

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

`fecha_dispersion = max(fecha_disponibilidad, P)`, where P is the next payout day: today before 01:00 Mexico City time, else tomorrow. If the dispersion of that day is no longer `proyectada` (possible only if a clock went back, or the clocks of two instances disagree around 01:00), the request fails with `500` and changes nothing. The producer retries it, and the retry applies once P has moved on.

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
  proyectada --> absorbida: a newer due<br/>dispersion takes it
  proyectada --> enviada: freeze, money taken<br/>from the balance
  enviada --> pagada: the API says ok
  enviada --> fallida: GET says error,<br/>money back
  fallida --> enviada: after the next 1 AM,<br/>if the balance has<br/>the money, new key
  note right of proyectada
    Waits: no bank account,
    or the total is not above 0
  end note
  note right of enviada
    Waits: no final answer yet,
    asks again every minute
  end note
```

Each round:

1. **Send.** For each company whose due `proyectada` dispersions add up to more than 0, or that has a `fallida` one whose last attempt (`enviada_en`) was before the last 01:00:
   1. Get the bank account (5 s timeout, 3 tries). If the answer is 404, or the API fails: not sent in this round, the reason goes to `ultimo_error`, no money is taken.
   2. Freeze, in one DB transaction under the company lock:
      - The newest due `proyectada` dispersion adds the `monto` of the older due ones. If the total is above 0: the older ones become `absorbida` (`absorbida_por` = this one), `saldo_total −= monto`, `estado = enviada`, `intentos += 1`, store the bank account, commit. If not: nothing changes, it waits for more money.
      - A `fallida` dispersion is sent again the same way with its own transactions. It is never absorbed. Its money went back to the balance and may be spent since (for example by a `devolucion`), so it is sent only if, after the money above, both `saldo_total` and `saldo_disponible` still hold its `monto`. Else it waits for more money; it is never paid in parts.
   3. `POST /payouts` with the key `{dispersion_id}-{intentos}` and the stored request.
2. **Check.** For each `enviada` dispersion, `GET /payouts/{key}`:
   - `ok`: `pagada`.
   - `error`: `fallida`, the money goes back to `saldo_total`.
   - `no_encontrado`: `POST` again with the same key and the stored request.
   - `en_proceso`, or anything else: ask again in the next round.

The answer to a `POST` is used the same way, but an `error` from `POST` is checked with `GET` first. Money goes back only when `GET` answers `error`. Money and `estado` change only in one DB transaction under the company lock, and only if the dispersion is still `enviada` with the same `intentos`. A late answer for an old attempt does not change them.

Only a dispersion that was never sent can be absorbed, and only by the dispersion that is sent. This is one level only: a sent set of transactions never changes, and nothing is absorbed twice. The transaction rows do not change.

### 5.3 CSV report

`GET /dispersions/{dispersion_id}/report.csv`

- Columns: `transaction_id,tipo,monto,fecha_creacion,fecha_disponibilidad`. `monto` is in pesos with 2 decimals. `fecha_creacion` is in Mexico City time with its offset. A `transaction_id` with a comma, a quote or a line break is put in quotes (RFC 4180).
- It streams rows from a database cursor (chunked HTTP), 1,000 rows per `FETCH`. Nothing is loaded fully in memory: while it sent 2 million rows (133 MB), the service process stayed at about 10 MB.
- Rows: transactions with `fecha_dispersion` equal to the day of this dispersion, or to the day of a dispersion with `absorbida_por` = this one. Ordered by `(fecha_dispersion, seq)`. The days are passed as a list (`fecha_dispersion = ANY($2)`), so PostgreSQL reads the index in this order and does not sort. With a subquery instead of the list, it sorts all rows first.
- `monto` in the CSV has a sign: `cargo` is positive, `devolucion` and `contracargo` are negative.
- After the freeze, the set never changes, so the sum of `monto` always equals the dispersion `monto`. The dispersion row and the transaction rows are read in one `REPEATABLE READ, READ ONLY` transaction. The answer has the `monto` and `transacciones` of that row in the headers `x-dispersion-monto` and `x-dispersion-transacciones`. So for a `proyectada` dispersion the report is a snapshot, and its sum equals the header even if new transactions come during the download.
- Answers: `200` with the CSV. `404 {"error": "dispersion_no_encontrada"}`: unknown `dispersion_id`. `500 {"error": "error_interno"}`: database error before the first byte. A database error later closes the connection without the last chunk, so a cut file never looks complete.
- A download holds one database connection until it ends. Downloads have their own pool of 3 connections, so slow downloads never take the connections of transactions, reads and payouts.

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
- Each item is an object: `transaction_id` and `company_id` (strings of 1 to 255 bytes, no NUL), `tipo` (`cargo`, `devolucion` or `contracargo`), `monto` (a decimal string in pesos with up to 2 decimals, from `"0.01"` to `"1000000000.00"`: `"150"`, `"150.5"` or `"150.25"`), `fecha_creacion` (RFC 3339 with an offset; stored with microseconds), `fecha_disponibilidad` (`YYYY-MM-DD`).
- Answers:
  - `200` with one result per item, in the same order: `{"transaction_id": …, "estado": "aplicada"}` or `{"transaction_id": …, "estado": "rechazada", "motivo": "saldo_insuficiente"}`. A rejection is a business result, not an error.
  - `400 {"error": "solicitud_invalida", "detalle": …}`: an item is invalid. `409 {"error": "transaction_id_en_conflicto", "detalle": …}`: an item has a known `transaction_id` with different data. In both cases nothing is applied. Do not retry the same request.
  - `500 {"error": "error_interno"}`: the DB transaction failed and nothing is applied. Retry.
- A `200` answer means all items are stored and will not be lost.
- Retries: after a timeout, a connection error or a 5xx, send the same request again, with the same `transaction_id`s and a growing wait. We return the first answers again. Never make a new id for the same transaction.
- Order: we process the transactions of a company in the order they arrive. Do not send a new request for a company before you get the answer to the previous one. When a company sends a lot, put many transactions in one request.
- Why lists: one by one, with about 10 ms per answer, a company can send only about 100 transactions per second. The peak needs up to 5,000.

## 7. Capacity

### 7.1 Load test

`examples/load.rs` is a fake producer that follows section 6: 1,000 companies, 50 of them (5%) send 95% of the transactions, one request at a time per company with all its transactions made since the last request, at most one request every 100 ms. After each `200` it reads the balance until it shows the last transaction of the list, and checks `saldo_total`. The delay is counted per transaction, from sending its request until a balance read shows it.

```sh
DATABASE_URL=postgres://app:app@localhost:5432/balances cargo run --release
cargo run --release --example load   # second terminal; env: RATE=5000 SECS=60 HOT=50 TICK_MS=100 URL=http://localhost:8080
```

### 7.2 Results

MacBook Pro M4 Max (14 cores, 36 GB), PostgreSQL 18.7 in Docker Desktop (VM with 5 CPUs) with default settings, the service, the producer and the database on the same laptop. 60 s per run, no other work on the same PostgreSQL. Delays in ms:

| Scenario | p50 | p95 | p99 | max | Longest `POST` answer |
|---|---|---|---|---|---|
| A: peak 5,000/s, 50 hot companies (lists of about 10) | 2.9 | 6.4 | 11.1 | 49.1 | 38 |
| B: peak 5,000/s, the 95% in one company (lists of about 475) | 6.6 | 8.2 | 15.0 | 125.8 | 104 |
| C: average 1,000/s | 19.6 | 26.2 | 33.6 | 72.9 | 57 |
| Target | | < 100 | < 500 | | ≤ 1,000 (`devolucion`) |

In each run: 0 retries, 0 wrong `saldo_total`, and the first balance read after each `200` already showed the transaction. The projected dispersion changes in the same commit, so it has the same delay. In runs where other work ran at the same time on the same laptop and the same PostgreSQL (for example other test runs: each `#[sqlx::test]` drops a database, and that forces a checkpoint), p99 went up to 2.6 s. For production, PostgreSQL needs its own server, and checkpoints must be spread over time.

### 7.3 Estimates

- Peak (A): about 750 DB transactions/s (500 lists/s from the hot companies, 250 single transactions/s from the others), with the default pool of 10 connections.
- Storage: about 300 bytes per transaction with indexes, so about 86 M rows and 26 GB per day at 1,000/s. Archiving old data is needed in production and is out of scope here.
- 10× load (50,000/s): more service instances cost nothing (no state). The limit is the PostgreSQL write speed: about 50,000 rows/s in multi-row inserts, close to what one server can do. A hot company with the whole load needs lists of about 500 per request. For more companies, the next step is to split companies by `hash(company_id)` across databases. This does not help one very hot company: for it, the limit is one database with bigger lists (or `COPY`).
- High availability: two or more instances behind a load balancer. There is no leader, because all coordination is in PostgreSQL. PostgreSQL is one server here; a replica is out of scope.

## 8. Decisions

The decisions where the spec is not explicit, and why, are in [DECISIONS.md](DECISIONS.md).
