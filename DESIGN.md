# Design: balances and dispersions

Status: **draft** (task 0). The capacity numbers are first estimates. Task 9 will check them with a load test.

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

One Rust service and one PostgreSQL database. No message broker and no cache.

```mermaid
flowchart LR
  P[Transaction producer] -- "POST /transactions (sync HTTP)" --> API
  subgraph SVC [Rust service]
    API[HTTP API - axum]
    W[Ledger writer: one task, state in memory]
    S[Payout scheduler and reconciler]
  end
  API -- "command + reply channel" --> W
  S -- "freeze / release commands" --> W
  W -- "one commit per batch, every 5 ms or less" --> DB[(PostgreSQL)]
  API -- "reads" --> DB
  S -- "reads" --> DB
  S --> BA[Bank accounts API]
  S --> PA[Payments API]
```

**Main idea: every change of money goes through one writer task.**

- The writer keeps in memory what it needs to decide: `saldo_total` and the open dispersion of each company.
- It takes commands from one channel, in order: new transaction, freeze a dispersion, give back the money of a failed dispersion.
- It decides in memory. A refund check takes microseconds.
- It writes the results of a batch to PostgreSQL in one database transaction: every 5 ms, or every 1,000 commands, whichever comes first.
- It answers the caller **only after the commit**. A `2xx` answer means the data is on disk.

Why one writer, and not one writer per company or row locks in the database:

- Order and refund checks need all changes of a company in one sequence. One writer gives this without locks.
- A hot company is not a special case. Deciding 5,000 transactions per second in memory uses less than 1% of one CPU core. The real cost is the database write. Batching makes it about 200 commits per second, whatever the number of companies.
- If a commit fails, the process stops, restarts and loads its state again from the database. Nothing from the failed batch was confirmed, so the producer sends it again (see section 6). Memory and database never disagree.

Reads (`balance`, `dispersions`, CSV report) go directly to PostgreSQL. They see a change as soon as the writer commits it.

**Style:** synchronous HTTP for transactions, plus a scheduled batch for payouts. It is event-driven only inside the process (tokio channels).

Why no Kafka:

- A `devolucion` needs a synchronous answer. With Kafka we would have to build an extra request and reply flow.
- Kafka does not help with a hot company. Order per company means one partition and one consumer: the same single writer.
- It is one more system to run and one more point of failure. The task asks for the simplest solution that meets the requirements.

Kafka makes sense later, if other systems want to read the stream of transactions (see section 7).

## 3. Technology

| Part | Choice | Why |
|---|---|---|
| Runtime | Rust, tokio | Required. Async I/O for many HTTP calls at the same time |
| HTTP | axum | Standard tokio stack. Supports streaming responses for the CSV report |
| Database | PostgreSQL | ACID: one commit stores transactions, balance and dispersion together. Unique keys give idempotency. Streams large results with a cursor |
| DB access | sqlx | Async, plain SQL |
| Time | chrono, chrono-tz | `America/Mexico_City` for 01:00 and for "today" |
| External APIs | Rust traits, HTTP clients, fakes for tests | The APIs are out of scope |

Money is always integer centavos (`i64`) inside the system. Never floating point.

## 4. Data model

```sql
transactions (
  transaction_id        text PRIMARY KEY,
  company_id            text        NOT NULL,
  seq                   bigint      NOT NULL, -- order inside the company, set by the writer
  tipo                  text        NOT NULL, -- cargo | devolucion | contracargo
  monto                 bigint      NOT NULL, -- centavos, always > 0
  estado                text        NOT NULL, -- aplicada | rechazada
  fecha_creacion        timestamptz NOT NULL,
  fecha_disponibilidad  date        NOT NULL,
  fecha_dispersion      date,                 -- payout day of this row; NULL if rechazada
  recibida_en           timestamptz NOT NULL
);
-- index (company_id, fecha_dispersion, seq): CSV report

balances (
  company_id            text PRIMARY KEY,
  saldo_total           bigint NOT NULL,      -- applied transactions minus sent or paid dispersions
  ultima_transaccion_id text,
  actualizado_al        timestamptz
);

closed_days (                                 -- payout days closed at 01:00
  fecha                 date PRIMARY KEY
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
  absorbida_en    text,                       -- the sent dispersion that took this never-sent one
  idempotency_key text,                       -- dispersion_id + attempt number
  cuenta_bancaria jsonb,                      -- bank account stored at freeze, used by every retry
  payout_id       text,
  intentos        int    NOT NULL DEFAULT 0,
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

`fecha_dispersion = max(fecha_disponibilidad, last closed payout day + 1)`

The last closed payout day is one value for all companies: the latest row in `closed_days` (see 5.2). So a company with nothing to pay at 01:00 is closed too.

Money that is already available goes to the next payout that is not sent yet. A transaction that comes late goes to the next payout without any extra logic. In the same commit, the writer adds the amount to that dispersion row (`estado = proyectada`). This row is the projected dispersion, so it has the same delay as the balance.

We set `fecha_dispersion` on insert, so payouts never need a mass `UPDATE` of millions of rows at night.

## 5. Flows

### 5.1 Transaction

1. The producer sends `POST /transactions` or `POST /transactions/batch`.
2. The API checks the format and puts a command in the writer channel, together with a reply channel.
3. For each batch, the writer reads the `transaction_id`s it already knows (one query per batch) and also checks the ids seen earlier in the same batch. A known id gets the first answer again if the data is the same, or `409` if the data is different.
4. A new id is decided:
   - `cargo`: `saldo_total += monto`
   - `contracargo`: `saldo_total −= monto`, always
   - `devolucion`: `saldo_total −= monto` only if `saldo_total − monto ≥ 0`, else `rechazada`
5. The writer commits the batch (rows, balance, dispersion totals, availability totals), then answers.

### 5.2 Payout run

At 01:00 Mexico City time, the scheduler sends one `close day` command to the writer: from this moment, new transactions go to the next day. Then, for each company with a `proyectada` dispersion of today or earlier, or a `fallida` one:

```mermaid
stateDiagram-v2
  [*] --> proyectada
  proyectada --> proyectada: not sent this run, reason in ultimo_error
  proyectada --> absorbida: taken by the newer dispersion that is sent
  proyectada --> enviada: freeze OK, money taken from balance
  enviada --> enviada: timeout, 5xx or en_proceso, ask again with the same key
  enviada --> pagada: payments API estado ok
  enviada --> fallida: payments API estado error, money back to balance
  fallida --> enviada: next run, new attempt with a new key
```

1. **Get the bank account.** Timeout and a few retries with backoff. If the answer is 404, or the API still fails: not sent this run, the reason goes to `ultimo_error`. No money was taken, nothing else changes.
2. **Freeze**, a command to the writer:
   - the newest `proyectada` dispersion of the company takes the older `proyectada` ones (for example, not sent yesterday because `monto` was below 0);
   - a `fallida` dispersion is never taken: it is sent again with its own transactions;
   - checks `monto > 0` and `saldo_total − monto ≥ 0`.

   If the checks pass: the taken dispersions become `absorbida`, `saldo_total −= monto`, `estado = enviada`, `intentos += 1`, `idempotency_key = {dispersion_id}-{intentos}`, store the bank account, commit. Every retry of this attempt sends this stored request. Only after the commit do we call the payments API. If the checks fail: nothing changes, the reason goes to `ultimo_error`, and the next run tries again.
3. **`POST /payouts`:**
   - `estado: ok`: `pagada`.
   - `estado: error`: one writer command, in one commit, only if the dispersion is still `enviada`: `fallida`, money back to `saldo_total`. The same command a second time changes nothing. The next run sends the same dispersion again as a new attempt. No retry on the same day, because the error can be permanent (blocked account, wrong CLABE).
   - Timeout, connection error, HTTP 5xx: the result is unknown, and the money stays out of the balance. The reconciler calls `GET /payouts/{key}`. If the answer is `no_encontrado`, it sends `POST` again with the same key. The key makes a second payment impossible.
4. **Crash at any point:** at start, the reconciler takes every dispersion in `enviada`, and the run of the last closed day is done again for dispersions that are still `proyectada` or `fallida`.
5. **Missed run** (service down at 01:00): at start, and every minute, the scheduler checks whether the last closed day is before today and it is 01:00 or later. If so, it runs today's payout. `UNIQUE (company_id, fecha)` and the single writer prevent a double run.

Only a dispersion that was never sent can be taken, and only by the dispersion that is sent. It gets `absorbida_en` = that dispersion, and its `monto` is added to it. This is one level only: a sent set of transactions never changes, and nothing is taken twice. The transaction rows do not change.

### 5.3 CSV report

`GET /dispersions/{dispersion_id}/report.csv`

- It streams rows from a database cursor (chunked HTTP), ordered by `seq`. Nothing is loaded fully in memory.
- Rows: transactions with `fecha_dispersion` equal to the day of this dispersion, or to the day of a dispersion with `absorbida_en` = this one.
- `monto` in the CSV has a sign: `cargo` is positive, `devolucion` and `contracargo` are negative.
- After the freeze, the set never changes, so the sum of `monto` always equals the dispersion `monto`.
- `?despues_de={transaction_id}` lets a client continue a download that broke, after the last row it got. Only for frozen dispersions: a `proyectada` one can still change.

## 6. Producer contract (short version)

- HTTP + JSON. `POST /transactions` takes one transaction. `POST /transactions/batch` takes an ordered list.
- Answers (for `/batch`: one answer per item with its `transaction_id`, in the same order; a bad item does not stop the others):
  - `200 {"estado": "aplicada"}`
  - `200 {"estado": "rechazada", "motivo": "saldo_insuficiente"}`: a business result, not an error
  - `400`: invalid data, do not retry
  - `409`: same `transaction_id` with different data
  - `503`: overload, retry
- A `2xx` answer means the transaction is stored and will not be lost.
- Retries: after a timeout, a connection error or a 5xx, send again with the **same** `transaction_id`, with a growing wait. We return the first answer again. Never make a new id for the same transaction.
- Order: we process the transactions of a company in the order they arrive. Do not send the next transaction of a company before you get the answer to the previous one, or send them together in `/batch`.
- Why `/batch`: one by one, with about 10 ms per answer, a company can send only about 100 transactions per second. The peak needs up to 5,000.

## 7. Capacity (first estimate)

- Peak: 5,000 transactions/s. Writer: about 1–2 µs per decision, so less than 1% of one core.
- A batch every 5 ms: about 25 rows per commit, about 200 commits/s. One commit is one multi-row insert and a few upserts: about 1–3 ms on SSD.
- Balance delay: wait in the batch (≤ 5 ms) + commit (about 3 ms) + HTTP, so about 10 ms in the normal case. p99 depends mostly on PostgreSQL disk pauses. The budget is 500 ms.
- One company that sends the whole peak changes nothing. The writer does not care which company a command is for.
- Storage: about 86 M rows per day, about 15–25 GB per day with indexes. Archiving old data is needed in production and is out of scope here.
- 10× load (50,000/s): the writer still uses less than 10% of a core, with about 250 rows per commit. The limit becomes the PostgreSQL write speed. Next step: split companies by `hash(company_id)` into N writers, each with its own database or partition. A very hot company stays on one shard, which is fine: one writer can decide far more than 50,000 per second.
- High availability: two instances. Only the one that holds a PostgreSQL advisory lock runs the writer and the scheduler. The writer holds the lock on the same database connection it writes with, and stops at once if this connection breaks, so two writers never run together. The other instance then gets the lock, loads the state and continues.

## 8. Open points (to move to DECISIONS.md)

- A payout run pays all available money that is not paid yet, not only the transactions of one day. Older not-sent dispersions are added to the newest one. A failed one is sent again on its own, so a company can get two payouts on the same day.
- A chargeback can make the balance negative. The debt is paid from later dispersions.
- No payout if `saldo_total` would go below 0 after it.
- The `fecha` of a dispersion is the payout day, not the `fecha_disponibilidad` of each transaction.
- Only `estado: error` in the body is a failed payout. A timeout or an HTTP 5xx means "unknown".
- Order means arrival order inside one company.
- Amounts in JSON: pesos with 2 decimals, as in the examples. The producer sends `monto` as a decimal string, for example `"150.25"`, so no floating point is used.
