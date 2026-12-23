//! Read endpoints: the balance of a company and its dispersions of one day (DESIGN.md section 5.4).
//! They read PostgreSQL directly, so they see a change as soon as it is committed.

use axum::{
    Json,
    extract::{Path, Query, State, rejection::QueryRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize, Serializer};
use sqlx::PgPool;

use crate::{clients::pesos, domain};

/// `GET /companies/{company_id}/balance`
pub async fn balance(
    State(pool): State<PgPool>,
    Path(company_id): Path<String>,
) -> Result<Json<Balance>, Error> {
    let today = domain::today(Utc::now());
    // One statement, so the balance and its future totals come from the same snapshot:
    // a transaction commits both together. One row per future date, or one row of NULLs.
    let rows: Vec<BalanceRow> = sqlx::query_as(
        "SELECT b.saldo_total, b.ultima_transaccion_id, b.actualizado_al, a.fecha_disponibilidad, a.monto
         FROM balances b
         LEFT JOIN availability_totals a
           ON a.company_id = b.company_id AND a.fecha_disponibilidad > $2
         WHERE b.company_id = $1",
    )
    .bind(&company_id)
    .bind(today)
    .fetch_all(&pool)
    .await?;
    let Some(first) = rows.first() else {
        return Err(Error::CompanyNoEncontrada);
    };
    let future: Vec<(NaiveDate, i64)> = rows
        .iter()
        .filter_map(|r| Some((r.fecha_disponibilidad?, r.monto?)))
        .collect();
    let saldos = domain::saldos(first.saldo_total, &future, today);
    Ok(Json(Balance {
        company_id,
        saldo_total: first.saldo_total,
        saldo_disponible: saldos.saldo_disponible,
        saldo_pendiente: saldos.saldo_pendiente,
        actualizado_al: first.actualizado_al,
        ultima_transaccion_id: first.ultima_transaccion_id.clone(),
    }))
}

#[derive(sqlx::FromRow)]
struct BalanceRow {
    saldo_total: i64,
    ultima_transaccion_id: Option<String>,
    actualizado_al: Option<DateTime<Utc>>,
    fecha_disponibilidad: Option<NaiveDate>,
    monto: Option<i64>,
}

#[derive(Serialize)]
pub struct Balance {
    company_id: String,
    #[serde(serialize_with = "as_pesos")]
    saldo_total: i64,
    #[serde(serialize_with = "as_pesos")]
    saldo_disponible: i64,
    #[serde(serialize_with = "as_pesos")]
    saldo_pendiente: i64,
    #[serde(serialize_with = "as_mx_time_opt")]
    actualizado_al: Option<DateTime<Utc>>,
    ultima_transaccion_id: Option<String>,
}

#[derive(Deserialize)]
pub struct FechaQuery {
    fecha: Option<String>,
}

/// `GET /companies/{company_id}/dispersions?fecha=YYYY-MM-DD`: the dispersion of that payout day,
/// in any `estado`. A list, as in the spec; there is at most one per company and day.
pub async fn dispersions(
    State(pool): State<PgPool>,
    Path(company_id): Path<String>,
    query: Result<Query<FechaQuery>, QueryRejection>,
) -> Result<Json<Dispersions>, Error> {
    // Only exact `YYYY-MM-DD`: chrono alone also takes `2026-1-2`.
    let fecha = query
        .ok()
        .and_then(|Query(q)| q.fecha)
        .and_then(|f| {
            NaiveDate::parse_from_str(&f, "%Y-%m-%d")
                .ok()
                .filter(|d| d.to_string() == f)
        })
        .ok_or(Error::FechaInvalida)?;
    let dispersiones: Vec<Dispersion> = sqlx::query_as(
        "SELECT dispersion_id, monto, estado, transacciones, creada_en, enviada_en, resuelta_en,
                intentos, ultimo_error, absorbida_por
         FROM dispersions WHERE company_id = $1 AND fecha = $2",
    )
    .bind(&company_id)
    .bind(fecha)
    .fetch_all(&pool)
    .await?;
    if dispersiones.is_empty() {
        let known = sqlx::query("SELECT 1 FROM balances WHERE company_id = $1")
            .bind(&company_id)
            .fetch_optional(&pool)
            .await?;
        if known.is_none() {
            return Err(Error::CompanyNoEncontrada);
        }
    }
    Ok(Json(Dispersions {
        company_id,
        fecha: fecha.to_string(),
        dispersiones,
    }))
}

#[derive(Serialize)]
pub struct Dispersions {
    company_id: String,
    fecha: String,
    dispersiones: Vec<Dispersion>,
}

#[derive(Serialize, sqlx::FromRow)]
pub struct Dispersion {
    dispersion_id: String,
    #[serde(serialize_with = "as_pesos")]
    monto: i64,
    estado: String,
    transacciones: i64,
    #[serde(serialize_with = "as_mx_time")]
    creada_en: DateTime<Utc>,
    #[serde(serialize_with = "as_mx_time_opt")]
    enviada_en: Option<DateTime<Utc>>,
    #[serde(serialize_with = "as_mx_time_opt")]
    resuelta_en: Option<DateTime<Utc>>,
    intentos: i32,
    ultimo_error: Option<String>,
    /// Only for `estado = absorbida`: the sent dispersion that took its money.
    absorbida_por: Option<String>,
}

pub enum Error {
    CompanyNoEncontrada,
    FechaInvalida,
    Db(sqlx::Error),
}

impl From<sqlx::Error> for Error {
    fn from(e: sqlx::Error) -> Self {
        Error::Db(e)
    }
}

/// `{"error": "<code>"}`: 404 `company_no_encontrada`, 400 `fecha_invalida`, 500 `error_interno`.
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let (status, code) = match self {
            Error::CompanyNoEncontrada => (StatusCode::NOT_FOUND, "company_no_encontrada"),
            Error::FechaInvalida => (StatusCode::BAD_REQUEST, "fecha_invalida"),
            Error::Db(e) => {
                eprintln!("read failed: {e}");
                (StatusCode::INTERNAL_SERVER_ERROR, "error_interno")
            }
        };
        (status, Json(serde_json::json!({ "error": code }))).into_response()
    }
}

/// Centavos as a JSON number in pesos with 2 decimals: 800000 is `8000.00`.
fn as_pesos<S: Serializer>(centavos: &i64, s: S) -> Result<S::Ok, S::Error> {
    pesos(*centavos).serialize(s)
}

/// Mexico City time with milliseconds: `2026-12-01T14:32:10.123-06:00`.
fn as_mx_time<S: Serializer>(t: &DateTime<Utc>, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(
        &t.with_timezone(&domain::TZ)
            .format("%Y-%m-%dT%H:%M:%S%.3f%:z"),
    )
}

fn as_mx_time_opt<S: Serializer>(t: &Option<DateTime<Utc>>, s: S) -> Result<S::Ok, S::Error> {
    match t {
        Some(t) => as_mx_time(t, s),
        None => s.serialize_none(),
    }
}

#[cfg(test)]
mod tests {
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use chrono::{Days, Utc};
    use sqlx::PgPool;
    use tower::ServiceExt;

    use crate::domain;

    async fn get(pool: &PgPool, uri: &str) -> (StatusCode, String) {
        let req = Request::get(uri).body(Body::empty()).unwrap();
        let resp = crate::api::router(pool.clone(), pool.clone())
            .oneshot(req)
            .await
            .unwrap();
        let status = resp.status();
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn balance_splits_available_and_pending_money(pool: PgPool) {
        let today = domain::today(Utc::now());
        let tomorrow = today + Days::new(1);
        sqlx::raw_sql(
            "INSERT INTO balances VALUES
               ('cmp_1', 1250000, 'txn_98765', '2026-12-01T20:32:10.123456Z'),
               ('cmp_2', -500, NULL, NULL);
             INSERT INTO availability_totals VALUES
               ('cmp_1', '2000-01-01', 700000),
               ('cmp_1', '2999-01-01', -10000), -- a devolucion with a future date
               ('cmp_2', '2999-01-01', 1000);",
        )
        .execute(&pool)
        .await
        .unwrap();
        // Money of today is available, money of tomorrow is pending.
        sqlx::query(
            "INSERT INTO availability_totals VALUES ('cmp_1', $1, 100000), ('cmp_1', $2, 460000)",
        )
        .bind(today)
        .bind(tomorrow)
        .execute(&pool)
        .await
        .unwrap();

        let (status, body) = get(&pool, "/companies/cmp_1/balance").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            r#"{"company_id":"cmp_1","saldo_total":12500.00,"saldo_disponible":8000.00,"saldo_pendiente":4500.00,"actualizado_al":"2026-12-01T14:32:10.123-06:00","ultima_transaccion_id":"txn_98765"}"#
        );

        // After a payout and a contracargo the balance can be below 0.
        let (status, body) = get(&pool, "/companies/cmp_2/balance").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            r#"{"company_id":"cmp_2","saldo_total":-5.00,"saldo_disponible":-15.00,"saldo_pendiente":10.00,"actualizado_al":null,"ultima_transaccion_id":null}"#
        );
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn unknown_company_is_404(pool: PgPool) {
        let not_found = (
            StatusCode::NOT_FOUND,
            r#"{"error":"company_no_encontrada"}"#.to_string(),
        );
        assert_eq!(get(&pool, "/companies/cmp_x/balance").await, not_found);
        assert_eq!(
            get(&pool, "/companies/cmp_x/dispersions?fecha=2026-12-02").await,
            not_found
        );
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn dispersions_of_a_day_in_every_estado(pool: PgPool) {
        sqlx::raw_sql(
            "INSERT INTO balances (company_id) VALUES ('cmp_1'), ('cmp_2');
             INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones, estado,
                 intentos, cuenta_bancaria, payout_id, ultimo_error, creada_en, enviada_en, resuelta_en)
             VALUES
               ('dsp_555', 'cmp_1', '2026-12-02', 800000, 1532, 'proyectada', 0, NULL, NULL, NULL,
                '2026-12-01T06:00:00Z', NULL, NULL),
               ('dsp_2', 'cmp_1', '2026-12-01', 15025, 3, 'fallida', 2, '{}', 'pay_1', 'estado error: cuenta cerrada',
                '2026-11-30T15:00:00Z', '2026-12-01T07:00:05.5Z', '2026-12-01T07:10:00Z'),
               ('dsp_9', 'cmp_2', '2026-12-02', 100, 1, 'proyectada', 0, NULL, NULL, NULL,
                '2026-12-01T06:00:00Z', NULL, NULL);
             INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones, estado,
                 absorbida_por, creada_en)
             VALUES ('dsp_1', 'cmp_1', '2026-11-30', 5025, 1, 'absorbida', 'dsp_2', '2026-11-29T15:00:00Z');",
        )
        .execute(&pool)
        .await
        .unwrap();

        for (fecha, dispersion) in [
            (
                "2026-12-02",
                r#"{"dispersion_id":"dsp_555","monto":8000.00,"estado":"proyectada","transacciones":1532,"creada_en":"2026-12-01T00:00:00.000-06:00","enviada_en":null,"resuelta_en":null,"intentos":0,"ultimo_error":null,"absorbida_por":null}"#,
            ),
            (
                "2026-12-01",
                r#"{"dispersion_id":"dsp_2","monto":150.25,"estado":"fallida","transacciones":3,"creada_en":"2026-11-30T09:00:00.000-06:00","enviada_en":"2026-12-01T01:00:05.500-06:00","resuelta_en":"2026-12-01T01:10:00.000-06:00","intentos":2,"ultimo_error":"estado error: cuenta cerrada","absorbida_por":null}"#,
            ),
            (
                "2026-11-30",
                r#"{"dispersion_id":"dsp_1","monto":50.25,"estado":"absorbida","transacciones":1,"creada_en":"2026-11-29T09:00:00.000-06:00","enviada_en":null,"resuelta_en":null,"intentos":0,"ultimo_error":null,"absorbida_por":"dsp_2"}"#,
            ),
        ] {
            let (status, body) = get(
                &pool,
                &format!("/companies/cmp_1/dispersions?fecha={fecha}"),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{fecha}");
            assert_eq!(
                body,
                format!(
                    r#"{{"company_id":"cmp_1","fecha":"{fecha}","dispersiones":[{dispersion}]}}"#
                )
            );
        }

        // A known company without a dispersion that day.
        let (status, body) = get(&pool, "/companies/cmp_1/dispersions?fecha=2026-12-09").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            r#"{"company_id":"cmp_1","fecha":"2026-12-09","dispersiones":[]}"#
        );
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn bad_fecha_is_400(pool: PgPool) {
        sqlx::query("INSERT INTO balances (company_id) VALUES ('cmp_1')")
            .execute(&pool)
            .await
            .unwrap();
        for query in [
            "",
            "?fecha=",
            "?fecha=2026-13-01",
            "?fecha=2026-02-30",
            "?fecha=02-12-2026",
            "?fecha=2026-12-02T00:00:00",
            "?fecha=2026-1-2",
            "?fecha=2026-12-02&fecha=2026-12-03",
            "?dia=2026-12-02",
        ] {
            let got = get(&pool, &format!("/companies/cmp_1/dispersions{query}")).await;
            let bad = (
                StatusCode::BAD_REQUEST,
                r#"{"error":"fecha_invalida"}"#.to_string(),
            );
            assert_eq!(got, bad, "{query}");
        }
    }
}
