//! `POST /transactions` (DESIGN.md sections 5.1 and 6): one DB transaction per request, under the locks of the
//! balance rows of its companies.

use std::collections::{BTreeMap, HashMap};

use axum::{
    Json,
    body::Bytes,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Days, NaiveDate, Timelike, Utc};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sqlx::{PgConnection, PgPool};

use crate::domain::{self, Tipo};

/// A longer id may not fit in a B-tree index entry: the DB error would come back on every retry.
const MAX_ID_BYTES: usize = 255;

/// One item of the request body, before the checks.
#[derive(Deserialize)]
struct Item {
    transaction_id: String,
    company_id: String,
    tipo: String,
    monto: String,
    fecha_creacion: String,
    fecha_disponibilidad: String,
}

/// A valid transaction. Equal values mean the same transaction (a retry), also for a stored one.
#[derive(Debug, PartialEq)]
struct Txn {
    transaction_id: String,
    company_id: String,
    tipo: Tipo,
    monto: i64,
    fecha_creacion: DateTime<Utc>,
    fecha_disponibilidad: NaiveDate,
}

/// The answer for one item.
#[derive(Debug, PartialEq, Serialize)]
pub struct Resultado {
    transaction_id: String,
    estado: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    motivo: Option<&'static str>,
}

impl Resultado {
    fn new(transaction_id: &str, aplicada: bool) -> Self {
        Resultado {
            transaction_id: transaction_id.to_owned(),
            estado: estado(aplicada),
            motivo: (!aplicada).then_some("saldo_insuficiente"),
        }
    }
}

#[derive(Debug)]
pub enum Error {
    /// 400: an item is invalid. Nothing is applied.
    BadRequest(String),
    /// 409: a known `transaction_id` with different data. Nothing is applied.
    Conflict(String),
    /// 500: the DB transaction is rolled back. The producer sends the same request again.
    Internal(String),
}

impl From<sqlx::Error> for Error {
    fn from(e: sqlx::Error) -> Self {
        // The same new id came at the same time for another company (another lock), and that request
        // committed first: the id is known now, with other data.
        if e.as_database_error().and_then(|e| e.constraint()) == Some("transactions_pkey") {
            Error::Conflict("transaction_id is known with different data".into())
        } else {
            Error::Internal(e.to_string())
        }
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        match self {
            Error::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg).into_response(),
            Error::Conflict(msg) => (StatusCode::CONFLICT, msg).into_response(),
            Error::Internal(msg) => {
                eprintln!("POST /transactions: {msg}");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    }
}

pub async fn post_transactions(
    State(pool): State<PgPool>,
    body: Bytes,
) -> Result<Json<Vec<Resultado>>, Error> {
    Ok(Json(apply(&pool, &parse(&body)?, Utc::now).await?))
}

/// Checks the whole list before any DB access.
fn parse(body: &[u8]) -> Result<Vec<Txn>, Error> {
    let items: Vec<&RawValue> = serde_json::from_slice(body)
        .map_err(|e| Error::BadRequest(format!("the body must be a JSON list: {e}")))?;
    if items.is_empty() {
        return Err(Error::BadRequest("the list is empty".into()));
    }
    items
        .iter()
        .enumerate()
        .map(|(i, item)| txn(item).map_err(|e| Error::BadRequest(format!("item {i}: {e}"))))
        .collect()
}

fn txn(raw: &RawValue) -> Result<Txn, String> {
    // serde fills a struct from a positional array too, and from an intermediate map the last copy of a
    // repeated field wins. Parse each object straight into Item: a repeated field is an error.
    if !raw.get().starts_with('{') {
        return Err("must be a JSON object".into());
    }
    let item: Item = serde_json::from_str(raw.get()).map_err(|e| e.to_string())?;
    Ok(Txn {
        transaction_id: id("transaction_id", item.transaction_id)?,
        company_id: id("company_id", item.company_id)?,
        tipo: tipo(&item.tipo).ok_or("tipo must be cargo, devolucion or contracargo")?,
        monto: domain::parse_monto(&item.monto).ok_or(
            "monto must be a string of pesos above 0 with up to 2 decimals, like \"150.25\"",
        )?,
        fecha_creacion: fecha_creacion(&item.fecha_creacion).ok_or(
            "fecha_creacion must be RFC 3339 with an offset and at most 6 decimals of a second",
        )?,
        fecha_disponibilidad: fecha(&item.fecha_disponibilidad)
            .ok_or("fecha_disponibilidad must be YYYY-MM-DD")?,
    })
}

/// 1 to 255 bytes, no NUL (PostgreSQL text cannot hold it).
fn id(name: &str, s: String) -> Result<String, String> {
    if s.is_empty() || s.len() > MAX_ID_BYTES || s.contains('\0') {
        return Err(format!(
            "{name} must have 1 to {MAX_ID_BYTES} bytes and no NUL"
        ));
    }
    Ok(s)
}

/// RFC 3339 with at most 6 decimals of a second: `timestamptz` keeps microseconds, so finer digits would hide
/// a change of the data from the 409 check. Also no leap second: it is stored as the next second, and a retry
/// would get 409.
fn fecha_creacion(s: &str) -> Option<DateTime<Utc>> {
    // Count the digits in the string: chrono drops the digits after the ninth.
    let decimals = s.split_once('.').map_or(0, |(_, rest)| {
        rest.bytes().take_while(u8::is_ascii_digit).count()
    });
    let t = DateTime::parse_from_rfc3339(s).ok()?;
    (decimals <= 6 && t.nanosecond() < 1_000_000_000).then(|| t.to_utc())
}

/// Exactly `YYYY-MM-DD`: chrono alone also takes `2026-1-2` and `-5000-01-02` (PostgreSQL has no such date).
fn fecha(s: &str) -> Option<NaiveDate> {
    let d: NaiveDate = s.parse().ok()?;
    (s.len() == 10 && d.to_string() == s).then_some(d)
}

fn tipo(s: &str) -> Option<Tipo> {
    match s {
        "cargo" => Some(Tipo::Cargo),
        "devolucion" => Some(Tipo::Devolucion),
        "contracargo" => Some(Tipo::Contracargo),
        _ => None,
    }
}

fn tipo_str(tipo: Tipo) -> &'static str {
    match tipo {
        Tipo::Cargo => "cargo",
        Tipo::Devolucion => "devolucion",
        Tipo::Contracargo => "contracargo",
    }
}

fn estado(aplicada: bool) -> &'static str {
    if aplicada { "aplicada" } else { "rechazada" }
}

/// Applies the list in one DB transaction (DESIGN.md 5.1) and answers one result per item, in order.
/// `now` is read once, after the balance locks: a request that waited for a lock past 01:00 uses the new
/// payout day.
async fn apply(
    pool: &PgPool,
    txns: &[Txn],
    now: impl Fn() -> DateTime<Utc>,
) -> Result<Vec<Resultado>, Error> {
    let companies: Vec<&str> = txns.iter().map(|t| t.company_id.as_str()).collect();
    let ids: Vec<&str> = txns.iter().map(|t| t.transaction_id.as_str()).collect();
    let mut tx = pool.begin().await?;

    // Create and lock the balance rows, always in the order of company_id: no deadlock between requests.
    sqlx::query(
        "INSERT INTO balances (company_id) SELECT DISTINCT unnest($1::text[]) ORDER BY 1
         ON CONFLICT DO NOTHING",
    )
    .bind(&companies)
    .execute(&mut *tx)
    .await?;
    let mut saldos: HashMap<String, i64> = sqlx::query_as(
        "SELECT company_id, saldo_total FROM balances WHERE company_id = ANY($1)
         ORDER BY company_id FOR UPDATE",
    )
    .bind(&companies)
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .collect();
    let now = now();
    let payout_day = domain::payout_day(now);

    let stored: Vec<(Txn, bool)> =
        sqlx::query_as::<_, (String, String, String, i64, String, DateTime<Utc>, NaiveDate)>(
            "SELECT transaction_id, company_id, tipo, monto, estado, fecha_creacion, fecha_disponibilidad
             FROM transactions WHERE transaction_id = ANY($1)",
        )
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(|(transaction_id, company_id, t, monto, estado, fecha_creacion, fecha_disponibilidad)| {
            let tipo = tipo(&t).expect("tipo is checked by the schema");
            let txn = Txn {
                transaction_id,
                company_id,
                tipo,
                monto,
                fecha_creacion,
                fecha_disponibilidad,
            };
            (txn, estado == "aplicada")
        })
        .collect();
    // Days whose dispersion is no longer proyectada. A dispersion is due when its fecha < P, so this is
    // possible only if a clock went back.
    let closed: Vec<(String, NaiveDate)> = sqlx::query_as(
        "SELECT company_id, fecha FROM dispersions
         WHERE company_id = ANY($1) AND fecha >= $2 AND estado <> 'proyectada'",
    )
    .bind(&companies)
    .bind(payout_day)
    .fetch_all(&mut *tx)
    .await?;

    // The first answer for each id: the stored ones, then each new one as soon as it is decided.
    let mut first: HashMap<&str, (&Txn, bool)> = stored
        .iter()
        .map(|(t, aplicada)| (t.transaction_id.as_str(), (t, *aplicada)))
        .collect();
    let mut new: Vec<(&Txn, Option<NaiveDate>)> = Vec::new(); // fecha_dispersion, None if rechazada
    let mut results = Vec::with_capacity(txns.len());
    for t in txns {
        let aplicada = match first.get(t.transaction_id.as_str()) {
            Some(&(known, aplicada)) if known == t => aplicada,
            Some(_) => {
                return Err(Error::Conflict(format!(
                    "transaction_id {} is known with different data",
                    t.transaction_id
                )));
            }
            None => {
                let saldo = saldos
                    .get_mut(&t.company_id)
                    .expect("the balance row is locked");
                let fecha_dispersion = domain::decide(t.tipo, t.monto, *saldo).map(|delta| {
                    *saldo += delta;
                    let mut fecha = t.fecha_disponibilidad.max(payout_day);
                    while closed
                        .iter()
                        .any(|(c, f)| *c == t.company_id && *f == fecha)
                    {
                        fecha = fecha + Days::new(1);
                    }
                    fecha
                });
                new.push((t, fecha_dispersion));
                first.insert(&t.transaction_id, (t, fecha_dispersion.is_some()));
                fecha_dispersion.is_some()
            }
        };
        results.push(Resultado::new(&t.transaction_id, aplicada));
    }

    if !new.is_empty() {
        write(&mut tx, &new, &saldos, now).await?;
    }
    tx.commit().await?;
    Ok(results)
}

/// Stores the new transactions and adds them to the balances, the availability totals and the dispersions.
async fn write(
    conn: &mut PgConnection,
    new: &[(&Txn, Option<NaiveDate>)],
    saldos: &HashMap<String, i64>,
    now: DateTime<Utc>,
) -> Result<(), Error> {
    // Rows are inserted in list order, so seq follows the order inside each company.
    sqlx::query(
        "INSERT INTO transactions (transaction_id, company_id, tipo, monto, estado, fecha_creacion,
             fecha_disponibilidad, fecha_dispersion)
         SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::int8[], $5::text[],
             $6::timestamptz[], $7::date[], $8::date[])",
    )
    .bind(
        new.iter()
            .map(|(t, _)| t.transaction_id.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        new.iter()
            .map(|(t, _)| t.company_id.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        new.iter()
            .map(|(t, _)| tipo_str(t.tipo))
            .collect::<Vec<_>>(),
    )
    .bind(new.iter().map(|(t, _)| t.monto).collect::<Vec<_>>())
    .bind(
        new.iter()
            .map(|(_, f)| estado(f.is_some()))
            .collect::<Vec<_>>(),
    )
    .bind(
        new.iter()
            .map(|(t, _)| t.fecha_creacion)
            .collect::<Vec<_>>(),
    )
    .bind(
        new.iter()
            .map(|(t, _)| t.fecha_disponibilidad)
            .collect::<Vec<_>>(),
    )
    .bind(new.iter().map(|(_, f)| *f).collect::<Vec<_>>())
    .execute(&mut *conn)
    .await?;

    let mut ultima: BTreeMap<&str, &str> = BTreeMap::new(); // company -> its last new transaction
    let mut availability: BTreeMap<(&str, NaiveDate), i64> = BTreeMap::new();
    let mut dispersions: BTreeMap<(&str, NaiveDate), (i64, i64)> = BTreeMap::new(); // monto, transacciones
    for &(t, fecha_dispersion) in new {
        ultima.insert(&t.company_id, &t.transaction_id);
        if let Some(fecha) = fecha_dispersion {
            let monto = t.tipo.signed(t.monto);
            *availability
                .entry((&t.company_id, t.fecha_disponibilidad))
                .or_default() += monto;
            let (sum, count) = dispersions.entry((&t.company_id, fecha)).or_default();
            *sum += monto;
            *count += 1;
        }
    }

    sqlx::query(
        "UPDATE balances b SET saldo_total = u.saldo_total, ultima_transaccion_id = u.ultima,
             actualizado_al = $4
         FROM UNNEST($1::text[], $2::int8[], $3::text[]) AS u(company_id, saldo_total, ultima)
         WHERE b.company_id = u.company_id",
    )
    .bind(ultima.keys().copied().collect::<Vec<_>>())
    .bind(ultima.keys().map(|c| saldos[*c]).collect::<Vec<_>>())
    .bind(ultima.values().copied().collect::<Vec<_>>())
    .bind(now)
    .execute(&mut *conn)
    .await?;

    sqlx::query(
        "INSERT INTO availability_totals (company_id, fecha_disponibilidad, monto)
         SELECT * FROM UNNEST($1::text[], $2::date[], $3::int8[])
         ON CONFLICT (company_id, fecha_disponibilidad)
         DO UPDATE SET monto = availability_totals.monto + EXCLUDED.monto",
    )
    .bind(availability.keys().map(|k| k.0).collect::<Vec<_>>())
    .bind(availability.keys().map(|k| k.1).collect::<Vec<_>>())
    .bind(availability.values().copied().collect::<Vec<_>>())
    .execute(&mut *conn)
    .await?;

    // Only a proyectada dispersion may change. The closed days were skipped above under the lock, so a miss
    // here is a bug: fail and roll back rather than change a sent payout.
    let changed = sqlx::query(
        "INSERT INTO dispersions (company_id, fecha, monto, transacciones)
         SELECT * FROM UNNEST($1::text[], $2::date[], $3::int8[], $4::int8[])
         ON CONFLICT (company_id, fecha) DO UPDATE
         SET monto = dispersions.monto + EXCLUDED.monto,
             transacciones = dispersions.transacciones + EXCLUDED.transacciones
         WHERE dispersions.estado = 'proyectada'",
    )
    .bind(dispersions.keys().map(|k| k.0).collect::<Vec<_>>())
    .bind(dispersions.keys().map(|k| k.1).collect::<Vec<_>>())
    .bind(dispersions.values().map(|v| v.0).collect::<Vec<_>>())
    .bind(dispersions.values().map(|v| v.1).collect::<Vec<_>>())
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if changed != dispersions.len() as u64 {
        return Err(Error::Internal(
            "a dispersion that is not proyectada would change".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use serde_json::{Value, json};
    use std::cell::Cell;
    use std::time::Duration;
    use tower::ServiceExt;

    /// 12:00 in Mexico City (UTC-6): P is 2026-12-24.
    const NOON: &str = "2026-12-23T18:00:00Z";

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    fn date(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }

    fn at(s: &str) -> impl Fn() -> DateTime<Utc> + use<> {
        let t = utc(s);
        move || t
    }

    fn item(id: &str, company: &str, tipo: &str, monto: &str, disponibilidad: &str) -> Value {
        json!({
            "transaction_id": id, "company_id": company, "tipo": tipo, "monto": monto,
            "fecha_creacion": "2026-12-23T10:00:00-06:00", "fecha_disponibilidad": disponibilidad,
        })
    }

    fn txns(items: &[Value]) -> Vec<Txn> {
        parse(&serde_json::to_vec(items).unwrap()).unwrap()
    }

    async fn post(pool: &PgPool, items: &[Value]) -> Result<Vec<Resultado>, Error> {
        apply(pool, &txns(items), at(NOON)).await
    }

    fn estados(results: &[Resultado]) -> Vec<&str> {
        results.iter().map(|r| r.estado).collect()
    }

    async fn saldo(pool: &PgPool, company: &str) -> (i64, Option<String>) {
        sqlx::query_as(
            "SELECT saldo_total, ultima_transaccion_id FROM balances WHERE company_id = $1",
        )
        .bind(company)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    async fn actualizado(pool: &PgPool, company: &str) -> DateTime<Utc> {
        sqlx::query_scalar("SELECT actualizado_al FROM balances WHERE company_id = $1")
            .bind(company)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// (transaction_id, estado, fecha_dispersion) in seq order.
    async fn rows(pool: &PgPool, company: &str) -> Vec<(String, String, Option<NaiveDate>)> {
        sqlx::query_as(
            "SELECT transaction_id, estado, fecha_dispersion FROM transactions
             WHERE company_id = $1 ORDER BY seq",
        )
        .bind(company)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    async fn availability(pool: &PgPool, company: &str) -> Vec<(NaiveDate, i64)> {
        sqlx::query_as(
            "SELECT fecha_disponibilidad, monto FROM availability_totals
             WHERE company_id = $1 ORDER BY 1",
        )
        .bind(company)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    /// (fecha, monto, transacciones, estado)
    async fn dispersions(pool: &PgPool, company: &str) -> Vec<(NaiveDate, i64, i64, String)> {
        sqlx::query_as(
            "SELECT fecha, monto, transacciones, estado FROM dispersions WHERE company_id = $1 ORDER BY 1",
        )
        .bind(company)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    async fn count(pool: &PgPool, table: &str) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// Waits until a session of this test database waits for a lock.
    async fn wait_for_lock(pool: &PgPool) {
        for _ in 0..500 {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                 WHERE datname = current_database() AND wait_event_type = 'Lock')",
            )
            .fetch_one(pool)
            .await
            .unwrap();
            if waiting {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no session waits for a lock");
    }

    #[test]
    fn parse_takes_a_valid_list() {
        let mut second = item("t2", &"c".repeat(255), "devolucion", "150.5", "2026-12-24");
        second["fecha_creacion"] = json!("2026-12-23 16:00:00.123456Z"); // a space is RFC 3339 too
        second["extra"] = json!(1); // unknown fields are ignored
        let body = json!([item("t1", "c1", "cargo", "150", "2026-12-20"), second]);
        let got = parse(body.to_string().as_bytes()).unwrap();
        let expected = [
            Txn {
                transaction_id: "t1".into(),
                company_id: "c1".into(),
                tipo: Tipo::Cargo,
                monto: 15000,
                fecha_creacion: utc("2026-12-23T16:00:00Z"),
                fecha_disponibilidad: date("2026-12-20"),
            },
            Txn {
                transaction_id: "t2".into(),
                company_id: "c".repeat(255),
                tipo: Tipo::Devolucion,
                monto: 15050,
                fecha_creacion: utc("2026-12-23T16:00:00.123456Z"),
                fecha_disponibilidad: date("2026-12-24"),
            },
        ];
        assert_eq!(got, expected);
    }

    #[test]
    fn parse_rejects_any_bad_item() {
        let good = item("t1", "c1", "cargo", "1.00", "2026-12-24");
        // The bad item comes second: one bad item rejects the whole list.
        let with = |field: &str, value: Value| {
            let mut bad = good.clone();
            bad[field] = value;
            json!([good, bad]).to_string()
        };
        let without = |field: &str| {
            let mut bad = good.clone();
            bad.as_object_mut().unwrap().remove(field);
            json!([good, bad]).to_string()
        };
        let repeated = r#"{"transaction_id": "t2", "company_id": "c1", "company_id": "c2", "tipo": "cargo",
            "monto": "1.00", "fecha_creacion": "2026-12-23T10:00:00Z", "fecha_disponibilidad": "2026-12-24"}"#;
        let mut bodies = vec![
            String::new(),
            "not json".into(),
            "{}".into(),
            "[]".into(),
            json!([
                good,
                [
                    "t2",
                    "c1",
                    "cargo",
                    "1.00",
                    "2026-12-23T10:00:00Z",
                    "2026-12-24"
                ]
            ])
            .to_string(),
            format!("[{good}, {repeated}]"),
            without("monto"),
            with("company_id", Value::Null),
            with("monto", json!(1.0)),
            with("monto", json!("1.234")),
            with("monto", json!("0")),
            with("tipo", json!("abono")),
            with("transaction_id", json!("")),
            with("company_id", json!("c".repeat(256))),
            with("transaction_id", json!("t\u{0}2")),
            with("fecha_disponibilidad", json!("2026-1-2")),
            with("fecha_disponibilidad", json!("-5000-01-02")),
            with("fecha_disponibilidad", json!("+12026-01-02")),
            with("fecha_creacion", json!("2026-01-02T12:00:00UTC")),
            with("fecha_creacion", json!("2026-12-23T10:00:00")),
            with("fecha_creacion", json!("2026-12-23T10:00:00.123456789Z")),
            with("fecha_creacion", json!("2026-12-23T10:00:00.1234560001Z")),
            with("fecha_creacion", json!("2016-12-31T23:59:60Z")),
        ];
        bodies.push(with("fecha_creacion", json!("2026-12-23")));
        for body in bodies {
            let got = parse(body.as_bytes());
            assert!(matches!(got, Err(Error::BadRequest(_))), "{body}: {got:?}");
        }
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn applies_in_order_and_updates_every_total(pool: PgPool) {
        let items = [
            item("t1", "c1", "cargo", "100", "2026-12-20"), // available: next payout
            item("t2", "c1", "devolucion", "30", "2026-12-30"), // future: its own day
            item("t3", "c1", "contracargo", "10", "2026-12-23"), // today: next payout
            item("t4", "c2", "cargo", "0.05", "2026-12-24"),
        ];
        let got = post(&pool, &items).await.unwrap();
        assert_eq!(estados(&got), ["aplicada"; 4]);
        assert_eq!(got[0], Resultado::new("t1", true));

        assert_eq!(saldo(&pool, "c1").await, (6000, Some("t3".into())));
        assert_eq!(saldo(&pool, "c2").await, (5, Some("t4".into())));
        assert_eq!(actualizado(&pool, "c1").await, utc(NOON));
        let p = Some(date("2026-12-24"));
        let expected = [
            ("t1".into(), "aplicada".into(), p),
            ("t2".into(), "aplicada".into(), Some(date("2026-12-30"))),
            ("t3".into(), "aplicada".into(), p),
        ];
        assert_eq!(rows(&pool, "c1").await, expected);
        let expected = [
            (date("2026-12-20"), 10000),
            (date("2026-12-23"), -1000),
            (date("2026-12-30"), -3000),
        ];
        assert_eq!(availability(&pool, "c1").await, expected);
        let expected = [
            (date("2026-12-24"), 9000, 2, "proyectada".into()),
            (date("2026-12-30"), -3000, 1, "proyectada".into()),
        ];
        assert_eq!(dispersions(&pool, "c1").await, expected);

        // A second request adds to the same rows.
        post(&pool, &[item("t5", "c1", "cargo", "1", "2026-12-20")])
            .await
            .unwrap();
        assert_eq!(saldo(&pool, "c1").await, (6100, Some("t5".into())));
        assert_eq!(
            availability(&pool, "c1").await[0],
            (date("2026-12-20"), 10100)
        );
        assert_eq!(
            dispersions(&pool, "c1").await[0],
            (date("2026-12-24"), 9100, 3, "proyectada".into())
        );
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn devolucion_without_money_is_rechazada(pool: PgPool) {
        let items = [
            item("d1", "c1", "devolucion", "50", "2026-12-20"),
            item("t1", "c1", "cargo", "100", "2026-12-20"),
            item("d2", "c1", "devolucion", "50", "2026-12-20"),
            item("d3", "c1", "devolucion", "50.01", "2026-12-20"),
        ];
        let got = post(&pool, &items).await.unwrap();
        assert_eq!(
            estados(&got),
            ["rechazada", "aplicada", "aplicada", "rechazada"]
        );
        let rechazada = Resultado {
            transaction_id: "d1".into(),
            estado: "rechazada",
            motivo: Some("saldo_insuficiente"),
        };
        assert_eq!(got[0], rechazada);
        assert_eq!(saldo(&pool, "c1").await, (5000, Some("d3".into())));
        assert_eq!(
            rows(&pool, "c1").await[0],
            ("d1".into(), "rechazada".into(), None)
        );
        let expected = [(date("2026-12-24"), 5000, 2, "proyectada".into())];
        assert_eq!(dispersions(&pool, "c1").await, expected);
        assert_eq!(
            availability(&pool, "c1").await,
            [(date("2026-12-20"), 5000)]
        );
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn retry_gets_the_first_answers_and_changes_nothing(pool: PgPool) {
        let mut cargo = item("t1", "c1", "cargo", "100", "2026-12-20");
        cargo["fecha_creacion"] = json!("2026-12-23T10:00:00.123456-06:00");
        let first = post(
            &pool,
            &[
                item("d1", "c1", "devolucion", "50", "2026-12-20"),
                cargo.clone(),
            ],
        )
        .await
        .unwrap();
        assert_eq!(estados(&first), ["rechazada", "aplicada"]);

        // The same instant written with another offset is the same data.
        cargo["fecha_creacion"] = json!("2026-12-23T16:00:00.123456Z");
        let items = txns(&[item("d1", "c1", "devolucion", "50", "2026-12-20"), cargo]);
        for _ in 0..2 {
            // A day later d1 is still rechazada, although the balance has the money now.
            let got = apply(&pool, &items, at("2026-12-24T18:00:00Z"))
                .await
                .unwrap();
            assert_eq!(got, first);
        }
        assert_eq!(saldo(&pool, "c1").await, (10000, Some("t1".into())));
        assert_eq!(actualizado(&pool, "c1").await, utc(NOON));
        assert_eq!(count(&pool, "transactions").await, 2);
        assert_eq!(
            dispersions(&pool, "c1").await,
            [(date("2026-12-24"), 10000, 1, "proyectada".into())]
        );
        assert_eq!(
            availability(&pool, "c1").await,
            [(date("2026-12-20"), 10000)]
        );
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn known_id_with_other_data_is_409_and_nothing_is_applied(pool: PgPool) {
        post(&pool, &[item("t1", "c1", "cargo", "1", "2026-12-20")])
            .await
            .unwrap();

        let stored_other = [
            item("t2", "c1", "cargo", "1", "2026-12-20"),
            item("t1", "c1", "cargo", "2", "2026-12-20"),
        ];
        let in_list_other = [
            item("t3", "c1", "cargo", "1", "2026-12-20"),
            item("t3", "c1", "cargo", "2", "2026-12-20"),
        ];
        let other_company = [item("t1", "c2", "cargo", "1", "2026-12-20")];
        for items in [&stored_other[..], &in_list_other, &other_company] {
            assert!(matches!(post(&pool, items).await, Err(Error::Conflict(_))));
        }
        assert_eq!(count(&pool, "transactions").await, 1);
        assert_eq!(count(&pool, "balances").await, 1);
        assert_eq!(saldo(&pool, "c1").await, (100, Some("t1".into())));

        // The same id twice with the same data: one transaction, the same answer twice.
        let twice = [
            item("t4", "c1", "cargo", "1", "2026-12-20"),
            item("t4", "c1", "cargo", "1", "2026-12-20"),
        ];
        assert_eq!(
            estados(&post(&pool, &twice).await.unwrap()),
            ["aplicada", "aplicada"]
        );
        assert_eq!(saldo(&pool, "c1").await, (200, Some("t4".into())));
        assert_eq!(
            dispersions(&pool, "c1").await,
            [(date("2026-12-24"), 200, 2, "proyectada".into())]
        );
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn parallel_requests_of_one_company_lose_nothing(pool: PgPool) {
        let mut set = tokio::task::JoinSet::new();
        for i in 0..20 {
            let pool = pool.clone();
            set.spawn(async move {
                post(
                    &pool,
                    &[item(&format!("t{i}"), "c1", "cargo", "1", "2026-12-20")],
                )
                .await
            });
        }
        while let Some(got) = set.join_next().await {
            assert_eq!(estados(&got.unwrap().unwrap()), ["aplicada"]);
        }
        assert_eq!(saldo(&pool, "c1").await.0, 2000);
        assert_eq!(
            dispersions(&pool, "c1").await,
            [(date("2026-12-24"), 2000, 20, "proyectada".into())]
        );

        // Two refunds never use the same money.
        post(&pool, &[item("t", "c2", "cargo", "10", "2026-12-20")])
            .await
            .unwrap();
        for i in 0..20 {
            let pool = pool.clone();
            set.spawn(async move {
                post(
                    &pool,
                    &[item(
                        &format!("d{i}"),
                        "c2",
                        "devolucion",
                        "1",
                        "2026-12-20",
                    )],
                )
                .await
            });
        }
        let mut aplicadas = 0;
        while let Some(got) = set.join_next().await {
            aplicadas += estados(&got.unwrap().unwrap())
                .iter()
                .filter(|e| **e == "aplicada")
                .count();
        }
        assert_eq!(aplicadas, 10);
        assert_eq!(saldo(&pool, "c2").await.0, 0);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn same_companies_in_another_order_do_not_deadlock(pool: PgPool) {
        // A deadlock makes PostgreSQL abort one of the transactions: that request would fail.
        let mut set = tokio::task::JoinSet::new();
        for i in 0..20 {
            let pool = pool.clone();
            let (a, b) = (
                item(&format!("a{i}"), "A", "cargo", "1", "2026-12-20"),
                item(&format!("b{i}"), "B", "cargo", "1", "2026-12-20"),
            );
            let items = if i % 2 == 0 { [a, b] } else { [b, a] };
            set.spawn(async move { post(&pool, &items).await });
        }
        while let Some(got) = set.join_next().await {
            assert_eq!(estados(&got.unwrap().unwrap()), ["aplicada", "aplicada"]);
        }
        assert_eq!(saldo(&pool, "A").await.0, 2000);
        assert_eq!(saldo(&pool, "B").await.0, 2000);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn after_01_00_mexico_city_the_payout_is_the_next_day(pool: PgPool) {
        let before = txns(&[item("t1", "c1", "cargo", "1", "2026-12-22")]);
        apply(&pool, &before, at("2026-12-23T06:59:59Z"))
            .await
            .unwrap(); // 00:59:59
        let after = txns(&[
            item("t2", "c1", "cargo", "1", "2026-12-22"),
            item("t3", "c1", "cargo", "1", "2026-12-30"),
        ]);
        apply(&pool, &after, at("2026-12-23T07:00:00Z"))
            .await
            .unwrap(); // 01:00:00
        let expected = [
            ("t1".into(), "aplicada".into(), Some(date("2026-12-23"))),
            ("t2".into(), "aplicada".into(), Some(date("2026-12-24"))),
            ("t3".into(), "aplicada".into(), Some(date("2026-12-30"))),
        ];
        assert_eq!(rows(&pool, "c1").await, expected);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn payout_day_is_taken_after_the_lock(pool: PgPool) {
        sqlx::query("INSERT INTO balances (company_id) VALUES ('c1')")
            .execute(&pool)
            .await
            .unwrap();
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM balances WHERE company_id = 'c1' FOR UPDATE")
            .execute(&mut *holder)
            .await
            .unwrap();

        // The request starts at 00:59:59 and gets the lock at 01:00:00.
        let clock = Cell::new(utc("2026-12-23T06:59:59Z"));
        let t1 = txns(&[item("t1", "c1", "cargo", "1", "2026-12-22")]);
        let request = apply(&pool, &t1, || clock.get());
        let release = async {
            wait_for_lock(&pool).await;
            clock.set(utc("2026-12-23T07:00:00Z"));
            holder.commit().await.unwrap();
        };
        let (got, ()) = tokio::join!(request, release);
        got.unwrap();
        assert_eq!(rows(&pool, "c1").await[0].2, Some(date("2026-12-24")));
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn a_day_whose_dispersion_is_sent_is_skipped(pool: PgPool) {
        sqlx::raw_sql(
            "INSERT INTO balances (company_id) VALUES ('c1');
             INSERT INTO dispersions (company_id, fecha, monto, transacciones, estado, intentos,
                 cuenta_bancaria, enviada_en)
             VALUES ('c1', '2026-12-24', 100, 1, 'enviada', 1, '{}', now()),
                    ('c1', '2026-12-25', 100, 1, 'enviada', 1, '{}', now())",
        )
        .execute(&pool)
        .await
        .unwrap();
        let items = [
            item("t1", "c1", "cargo", "1", "2026-12-20"),
            item("t2", "c1", "cargo", "1", "2026-12-25"),
            item("t3", "c1", "cargo", "1", "2026-12-27"),
        ];
        post(&pool, &items).await.unwrap();
        let expected = [
            ("t1".into(), "aplicada".into(), Some(date("2026-12-26"))),
            ("t2".into(), "aplicada".into(), Some(date("2026-12-26"))),
            ("t3".into(), "aplicada".into(), Some(date("2026-12-27"))),
        ];
        assert_eq!(rows(&pool, "c1").await, expected);
        let expected = [
            (date("2026-12-24"), 100, 1, "enviada".into()),
            (date("2026-12-25"), 100, 1, "enviada".into()),
            (date("2026-12-26"), 200, 2, "proyectada".into()),
            (date("2026-12-27"), 100, 1, "proyectada".into()),
        ];
        assert_eq!(dispersions(&pool, "c1").await, expected);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn the_same_new_id_for_another_company_at_the_same_time_is_409(pool: PgPool) {
        // Another request stored txn_x for company z and has not committed yet.
        let mut other = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO transactions (transaction_id, company_id, tipo, monto, estado, fecha_creacion,
                 fecha_disponibilidad, fecha_dispersion)
             VALUES ('txn_x', 'z', 'cargo', 100, 'aplicada', now(), '2026-12-20', '2026-12-24')",
        )
        .execute(&mut *other)
        .await
        .unwrap();

        let mine = txns(&[item("txn_x", "a", "cargo", "1", "2026-12-20")]);
        let release = async {
            wait_for_lock(&pool).await; // this request waits on the insert of txn_x
            other.commit().await.unwrap();
        };
        let (got, ()) = tokio::join!(apply(&pool, &mine, at(NOON)), release);
        assert!(matches!(got, Err(Error::Conflict(_))), "{got:?}");
        assert_eq!(count(&pool, "balances").await, 0);
        assert_eq!(count(&pool, "dispersions").await, 0);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn a_failed_write_applies_nothing_and_the_retry_applies_once(pool: PgPool) {
        sqlx::raw_sql(
            "CREATE FUNCTION fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'disk full'; END $$;
             CREATE TRIGGER fail BEFORE INSERT OR UPDATE ON dispersions FOR EACH ROW EXECUTE FUNCTION fail();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let items = [
            item("t1", "c1", "cargo", "1", "2026-12-20"),
            item("t2", "c2", "cargo", "1", "2026-12-20"),
        ];
        assert!(matches!(post(&pool, &items).await, Err(Error::Internal(_))));
        for table in [
            "balances",
            "transactions",
            "availability_totals",
            "dispersions",
        ] {
            assert_eq!(count(&pool, table).await, 0, "{table}");
        }

        sqlx::query("DROP TRIGGER fail ON dispersions")
            .execute(&pool)
            .await
            .unwrap();
        for _ in 0..2 {
            assert_eq!(
                estados(&post(&pool, &items).await.unwrap()),
                ["aplicada", "aplicada"]
            );
        }
        assert_eq!(count(&pool, "transactions").await, 2);
        assert_eq!(saldo(&pool, "c1").await.0, 100);
        assert_eq!(
            dispersions(&pool, "c1").await,
            [(date("2026-12-24"), 100, 1, "proyectada".into())]
        );
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn http_answers(pool: PgPool) {
        let app = crate::api::router(pool);
        let send = async |body: Value| {
            let request = Request::post("/transactions")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            (status, body)
        };

        let items = json!([
            item("t1", "c1", "cargo", "1", "2026-12-20"),
            item("t2", "c1", "devolucion", "5", "2026-12-20"),
        ]);
        let (status, body) = send(items).await;
        assert_eq!(status, StatusCode::OK);
        let expected = json!([
            {"transaction_id": "t1", "estado": "aplicada"},
            {"transaction_id": "t2", "estado": "rechazada", "motivo": "saldo_insuficiente"},
        ]);
        assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), expected);

        assert_eq!(send(json!([])).await.0, StatusCode::BAD_REQUEST);
        let other = json!([item("t1", "c1", "cargo", "2", "2026-12-20")]);
        assert_eq!(send(other).await.0, StatusCode::CONFLICT);
    }
}
