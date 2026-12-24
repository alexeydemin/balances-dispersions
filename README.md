# Balances and dispersions

A Rust service that keeps the balance of each company from its transactions, and every day after 01:00 Mexico City time pays the available money to the company (a dispersion). One stateless service (tokio, axum, sqlx) and one PostgreSQL database.

- [DESIGN.md](DESIGN.md): architecture, data model, flows, producer contract, capacity.
- [DECISIONS.md](DECISIONS.md): decisions where the spec is not explicit, and why.
- [DECISIONS_EXTENDED.md](DECISIONS_EXTENDED.md): secondary trade-offs: the more complex options we did not take, and what our choice costs.

## Run

```sh
docker compose up --build
```

- PostgreSQL on port 5432, the service on port 8080. The service applies the migrations at start. `curl localhost:8080/health` answers `200` when the database answers.
- `fake-apis`: fake bank accounts and payments APIs ([src/bin/fake_apis.rs](src/bin/fake_apis.rs)), used by the payout loop. For other APIs: `BANK_ACCOUNTS_URL=http://… PAYMENTS_URL=http://… docker compose up`.
- `docker compose down` keeps the data, `docker compose down -v` deletes it.

## Tests

```sh
docker compose up -d --wait db && cargo test -- --include-ignored
```

- Rust 1.100, as in the Dockerfile.
- Tests that need the database have `#[ignore]`, so a plain `cargo test` runs without a database. `#[sqlx::test]` takes `DATABASE_URL` from `.env` and gives every test its own temporary database.
- HTTP is tested with the router in the process. The payout loop is tested with in-process fakes of the external APIs (`clients::fake`) that can play every failure.

## Demo

Start with an empty database:

```sh
docker compose down -v && docker compose up --build -d --wait
```

**1. Transactions.** A list, decided in order. `monto` is a string in pesos. `cmp_error` is the company whose payouts the fake payments API refuses (step 6).

```sh
curl -s localhost:8080/transactions -H 'content-type: application/json' -d '[
  {"transaction_id": "txn_1", "company_id": "cmp_123", "tipo": "cargo", "monto": "1000", "fecha_creacion": "2026-12-01T10:00:00-06:00", "fecha_disponibilidad": "2026-12-01"},
  {"transaction_id": "txn_2", "company_id": "cmp_123", "tipo": "cargo", "monto": "500.50", "fecha_creacion": "2026-12-01T10:05:00-06:00", "fecha_disponibilidad": "2099-12-31"},
  {"transaction_id": "txn_3", "company_id": "cmp_123", "tipo": "devolucion", "monto": "200", "fecha_creacion": "2026-12-01T11:00:00-06:00", "fecha_disponibilidad": "2026-12-01"},
  {"transaction_id": "txn_4", "company_id": "cmp_123", "tipo": "devolucion", "monto": "5000", "fecha_creacion": "2026-12-01T11:30:00-06:00", "fecha_disponibilidad": "2026-12-01"},
  {"transaction_id": "txn_5", "company_id": "cmp_123", "tipo": "contracargo", "monto": "50.25", "fecha_creacion": "2026-12-01T12:00:00-06:00", "fecha_disponibilidad": "2026-12-01"},
  {"transaction_id": "txn_6", "company_id": "cmp_error", "tipo": "cargo", "monto": "300", "fecha_creacion": "2026-12-01T12:00:00-06:00", "fecha_disponibilidad": "2026-12-01"}
]'
```

```json
[{"transaction_id":"txn_1","estado":"aplicada"},{"transaction_id":"txn_2","estado":"aplicada"},{"transaction_id":"txn_3","estado":"aplicada"},{"transaction_id":"txn_4","estado":"rechazada","motivo":"saldo_insuficiente"},{"transaction_id":"txn_5","estado":"aplicada"},{"transaction_id":"txn_6","estado":"aplicada"}]
```

The same request again gets the same answer and changes nothing: a retry is safe.

**2. Balance.** `txn_2` is available only in 2099, so it is pending.

```sh
curl -s localhost:8080/companies/cmp_123/balance
```

```json
{"company_id":"cmp_123","saldo_total":1250.25,"saldo_disponible":749.75,"saldo_pendiente":500.50,"actualizado_al":"…","ultima_transaccion_id":"txn_5"}
```

**3. Dispersions.** Available money goes to the next payout day: tomorrow, or today before 01:00 Mexico City time. Read that day from the database:

```sh
FECHA=$(docker compose exec -T db psql -U app -d balances -Atc \
  "SELECT min(fecha) FROM dispersions WHERE company_id = 'cmp_123'")
curl -s "localhost:8080/companies/cmp_123/dispersions?fecha=$FECHA"
```

```json
{"company_id":"cmp_123","fecha":"…","dispersiones":[{"dispersion_id":"dsp_…","monto":749.75,"estado":"proyectada","transacciones":3,"creada_en":"…","enviada_en":null,"resuelta_en":null,"intentos":0,"ultimo_error":null,"absorbida_por":null}]}
```

**4. CSV report.** The sum of `monto` equals the dispersion `monto`, also in the header `x-dispersion-monto`.

```sh
DSP=$(curl -s "localhost:8080/companies/cmp_123/dispersions?fecha=$FECHA" | grep -o 'dsp_[^"]*')
curl -si localhost:8080/dispersions/$DSP/report.csv
```

```
HTTP/1.1 200 OK
content-type: text/csv; charset=utf-8
x-dispersion-monto: 749.75
x-dispersion-transacciones: 3
…

transaction_id,tipo,monto,fecha_creacion,fecha_disponibilidad
txn_1,cargo,1000.00,2026-12-01T10:00:00-06:00,2026-12-01
txn_3,devolucion,-200.00,2026-12-01T11:00:00-06:00,2026-12-01
txn_5,contracargo,-50.25,2026-12-01T12:00:00-06:00,2026-12-01
```

**5. Payout.** The payout loop runs every minute and sends a dispersion after 01:00 Mexico City time of its payout day. To see it now, move the payout day into the past, for the dispersions and for their transactions (the report finds the transactions by this day):

```sh
docker compose exec -T db psql -U app -d balances -c "
  UPDATE transactions SET fecha_dispersion = '2026-12-01' WHERE fecha_dispersion = '$FECHA';
  UPDATE dispersions SET fecha = '2026-12-01' WHERE fecha = '$FECHA';"
```

Within a minute the dispersion is `pagada`, and its money is out of the balance:

```sh
curl -s "localhost:8080/companies/cmp_123/dispersions?fecha=2026-12-01"
curl -s localhost:8080/companies/cmp_123/balance
docker compose logs fake-apis
```

```
{"company_id":"cmp_123","fecha":"2026-12-01","dispersiones":[{"dispersion_id":"dsp_…","monto":749.75,"estado":"pagada","transacciones":3,…,"intentos":1,"ultimo_error":null,"absorbida_por":null}]}
{"company_id":"cmp_123","saldo_total":500.50,"saldo_disponible":0.00,"saldo_pendiente":500.50,…}
fake-apis-1  | POST /payouts dsp_…-1 cmp_123 monto 749.75: "ok"
```

**6. Money back.** The fake payments API refuses the payout of `cmp_error`. The loop asks `GET /payouts/{key}`, which also says `error`, so the dispersion is `fallida` and its money is back in the balance. It is sent again, with a new key, after the next 01:00.

```sh
curl -s "localhost:8080/companies/cmp_error/dispersions?fecha=2026-12-01"
curl -s localhost:8080/companies/cmp_error/balance
```

```
{"company_id":"cmp_error","fecha":"2026-12-01","dispersiones":[{"dispersion_id":"dsp_…","monto":300.00,"estado":"fallida",…,"intentos":1,"ultimo_error":"fake: cuenta bloqueada","absorbida_por":null}]}
{"company_id":"cmp_error","saldo_total":300.00,"saldo_disponible":300.00,"saldo_pendiente":0.00,…}
```

## API

| Endpoint | Answer |
|---|---|
| `POST /transactions` | `200`: one result per item, in order: `aplicada`, or `rechazada` with `motivo: saldo_insuficiente`. Contract: DESIGN.md section 6 |
| `GET /companies/{company_id}/balance` | `200`: the balance |
| `GET /companies/{company_id}/dispersions?fecha=YYYY-MM-DD` | `200`: the dispersion of that payout day, in any `estado`, in a list |
| `GET /dispersions/{dispersion_id}/report.csv` | `200`: the CSV, streamed. Headers `x-dispersion-monto`, `x-dispersion-transacciones` |
| `GET /health` | `200`, or `503` without a body when the database does not answer |

Formats:

- `monto` in a request: a decimal string in pesos with up to 2 decimals (`"150.25"`), at most `"1000000000.00"`.
- Amounts in answers: JSON numbers in pesos with exactly 2 decimals (`8000.00`). In the CSV the same, with a sign: `devolucion` and `contracargo` are negative.
- Times: Mexico City time with milliseconds (`2026-12-01T14:32:10.123-06:00`). `fecha_creacion` in the CSV keeps the microseconds it is stored with.

Errors have one format, `{"error": "<code>"}`:

| Status | `error` | When |
|---|---|---|
| `400` | `solicitud_invalida` | `POST /transactions`: the body is not a list of valid transactions. `detalle` says which item and why. Nothing is applied; do not send the same request again. |
| `409` | `transaction_id_en_conflicto` | `POST /transactions`: a known `transaction_id` with different data. `detalle` names it. Nothing is applied. |
| `400` | `fecha_invalida` | dispersions: `fecha` is missing or is not a `YYYY-MM-DD` date |
| `404` | `company_no_encontrada` | balance, dispersions: the company never sent a transaction |
| `404` | `dispersion_no_encontrada` | report: unknown `dispersion_id` |
| `500` | `error_interno` | any endpoint: the database failed. Nothing is applied; retry. |

Only axum's own answers have another format (plain text or empty): `413` for a body over 2 MB, `404` for an unknown path, `405` for a wrong method. A database error in the middle of a CSV download closes the connection without the last chunk, so a cut file never looks complete.

## Code

| File | What |
|---|---|
| `src/domain.rs` | Money, transaction rules, payout day, `saldo_disponible` and `saldo_pendiente`. No database, no network |
| `src/intake.rs` | `POST /transactions` |
| `src/reads.rs` | Balance and dispersions |
| `src/report.rs` | CSV report |
| `src/payouts.rs` | Payout loop |
| `src/clients.rs` | HTTP clients of the bank accounts and payments APIs, fakes for tests |
| `src/api.rs`, `src/main.rs` | Router and `/health`; start: migrations, payout loop, HTTP server |
| `src/bin/fake_apis.rs` | Fake APIs for the demo |
| `migrations/` | Schema. `src/db.rs` tests that its constraints refuse bad rows |

The payout loop, who calls whom in `src/payouts.rs`:

```
run                       every minute
├─ send                   which companies have a payout to send
│  └─ send_company        one company
│     ├─ bank_account     step 1: get the bank account
│     ├─ freeze           step 2: take the money from the balance, estado = enviada
│     └─ post             step 3: POST /payouts; ok → finish
└─ check                  GET /payouts/{key} for every dispersion with estado = enviada
   ├─ finish              step 4: ok → pagada; error → fallida, the money goes back
   └─ post                no_encontrado → send the same request again
```
