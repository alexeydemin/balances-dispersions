//! CSV report of a dispersion, streamed from a database cursor (DESIGN.md section 5.3).

use std::fmt::Write;

use axum::{
    body::Body,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use futures_util::{StreamExt, stream};
use sqlx::{PgPool, Postgres, Transaction};

use crate::domain::{TZ, Tipo, pesos};

const HEADER: &str = "transaction_id,tipo,monto,fecha_creacion,fecha_disponibilidad\n";

type Row = (String, String, i64, DateTime<Utc>, NaiveDate);

/// `GET /dispersions/{dispersion_id}/report.csv`: 200 with the rows, 404 `dispersion_no_encontrada`.
///
/// Headers, cursor and rows come from one REPEATABLE READ snapshot, so the sum of `monto` in the body equals
/// the `x-dispersion-monto` header, also for a `proyectada` dispersion that changes during the download.
/// A database error after the headers aborts the response without its last chunk: a cut file is never complete.
// ponytail: one pool connection per download for its whole duration; a separate pool if downloads starve writes.
pub async fn report(State(pool): State<PgPool>, Path(dispersion_id): Path<String>) -> Response {
    match open(&pool, &dispersion_id).await {
        Ok(Some((monto, transacciones, tx))) => (
            [
                ("content-type", "text/csv; charset=utf-8".to_string()),
                ("x-dispersion-monto", pesos(monto)),
                ("x-dispersion-transacciones", transacciones.to_string()),
            ],
            Body::from_stream(rows(tx)),
        )
            .into_response(),
        Ok(None) => error(StatusCode::NOT_FOUND, "dispersion_no_encontrada"),
        Err(e) => {
            eprintln!("report {dispersion_id}: {e}");
            error(StatusCode::INTERNAL_SERVER_ERROR, "error_interno")
        }
    }
}

/// `{"error": "<code>"}`, as the other endpoints.
fn error(status: StatusCode, code: &str) -> Response {
    (status, axum::Json(serde_json::json!({ "error": code }))).into_response()
}

/// Reads the dispersion and opens the cursor over its rows and the rows of the dispersions it absorbed.
async fn open(
    pool: &PgPool,
    dispersion_id: &str,
) -> sqlx::Result<Option<(i64, i64, Transaction<'static, Postgres>)>> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await?;
    let dispersion: Option<(String, i64, i64, Vec<NaiveDate>)> = sqlx::query_as(
        "SELECT company_id, monto, transacciones, ARRAY(
                 SELECT fecha FROM dispersions a
                 WHERE a.company_id = d.company_id
                   AND (a.dispersion_id = d.dispersion_id OR a.absorbida_por = d.dispersion_id))
             FROM dispersions d WHERE dispersion_id = $1",
    )
    .bind(dispersion_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((company_id, monto, transacciones, fechas)) = dispersion else {
        return Ok(None);
    };
    // The days as an array, not a subquery: with `= ANY($2)` PostgreSQL reads the index in this order, no sort.
    sqlx::query(
        "DECLARE report NO SCROLL CURSOR FOR
         SELECT transaction_id, tipo, monto, fecha_creacion, fecha_disponibilidad FROM transactions
         WHERE company_id = $1 AND fecha_dispersion = ANY($2)
         ORDER BY fecha_dispersion, seq",
    )
    .bind(company_id)
    .bind(fechas)
    .execute(&mut *tx)
    .await?;
    Ok(Some((monto, transacciones, tx)))
}

/// The CSV body: the header, then one chunk per `FETCH`, so memory does not grow with the number of rows.
fn rows(
    tx: Transaction<'static, Postgres>,
) -> impl futures_util::Stream<Item = sqlx::Result<String>> {
    stream::once(async { Ok(HEADER.to_string()) }).chain(stream::try_unfold(
        tx,
        |mut tx| async move {
            let rows: Vec<Row> = sqlx::query_as("FETCH 1000 FROM report")
                .fetch_all(&mut *tx)
                .await?;
            if rows.is_empty() {
                tx.commit().await?;
                return Ok(None);
            }
            let mut chunk = String::with_capacity(rows.len() * 96);
            for (transaction_id, tipo, monto, fecha_creacion, fecha_disponibilidad) in rows {
                let monto = match tipo.as_str() {
                    "cargo" => Tipo::Cargo,
                    "devolucion" => Tipo::Devolucion,
                    "contracargo" => Tipo::Contracargo,
                    _ => return Err(sqlx::Error::Decode(format!("tipo {tipo}").into())),
                }
                .signed(monto);
                push_field(&mut chunk, &transaction_id);
                let fecha_creacion = fecha_creacion
                    .with_timezone(&TZ)
                    .to_rfc3339_opts(SecondsFormat::AutoSi, false);
                let monto = pesos(monto);
                writeln!(
                    chunk,
                    ",{tipo},{monto},{fecha_creacion},{fecha_disponibilidad}"
                )
                .unwrap();
            }
            Ok(Some((chunk, tx)))
        },
    ))
}

/// RFC 4180: a field with a comma, a quote or a line break goes in quotes, with quotes doubled.
fn push_field(out: &mut String, s: &str) {
    if s.contains([',', '"', '\r', '\n']) {
        write!(out, "\"{}\"", s.replace('"', "\"\"")).unwrap();
    } else {
        out.push_str(s);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::parse_monto;
    use axum::http::Request;
    use tower::ServiceExt;

    #[test]
    fn push_field_quotes_only_when_needed() {
        let mut out = String::new();
        for s in ["txn_1", "a,b", "say \"hi\"", "two\nlines", ""] {
            push_field(&mut out, s);
            out.push('|');
        }
        assert_eq!(out, "txn_1|\"a,b\"|\"say \"\"hi\"\"\"|\"two\nlines\"||");
    }

    /// cmp_1: dsp_2 (12-02) absorbed dsp_1 (12-01) and was sent; dsp_3 (12-03) is projected.
    /// Rows are inserted out of day order, so the report must order by (fecha_dispersion, seq).
    const DATA: &str = "
        INSERT INTO balances (company_id) VALUES ('cmp_1'), ('cmp_2');
        INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones) VALUES
            ('dsp_1', 'cmp_1', '2026-12-01', 225, 2),
            ('dsp_2', 'cmp_1', '2026-12-02', 950, 2),
            ('dsp_3', 'cmp_1', '2026-12-03', 999, 1),
            ('dsp_9', 'cmp_2', '2026-12-02', 777, 1);
        UPDATE dispersions SET estado = 'absorbida', absorbida_por = 'dsp_2' WHERE dispersion_id = 'dsp_1';
        UPDATE dispersions SET estado = 'enviada', monto = 1175, transacciones = 4, intentos = 1,
            cuenta_bancaria = '{}', enviada_en = now() WHERE dispersion_id = 'dsp_2';
        INSERT INTO transactions (transaction_id, company_id, tipo, monto, estado,
            fecha_creacion, fecha_disponibilidad, fecha_dispersion) VALUES
            ('txn_a', 'cmp_1', 'cargo', 1000, 'aplicada', '2026-12-01T14:32:10.123-06:00', '2026-12-02', '2026-12-02'),
            ('txn_b', 'cmp_1', 'cargo', 250, 'aplicada', '2026-12-01T00:00:00Z', '2026-12-01', '2026-12-01'),
            ('txn_c', 'cmp_1', 'devolucion', 300, 'rechazada', '2026-12-01T10:00:00-06:00', '2026-12-01', NULL),
            ('txn_d', 'cmp_1', 'contracargo', 50, 'aplicada', '2026-12-01T10:00:00-06:00', '2026-11-30', '2026-12-02'),
            ('txn,\"e\"', 'cmp_1', 'devolucion', 25, 'aplicada', '2026-12-01T10:00:00-06:00', '2026-12-01', '2026-12-01'),
            ('txn_f', 'cmp_1', 'cargo', 999, 'aplicada', '2026-12-01T10:00:00-06:00', '2026-12-03', '2026-12-03'),
            ('txn_g', 'cmp_2', 'cargo', 777, 'aplicada', '2026-12-01T10:00:00-06:00', '2026-12-02', '2026-12-02');
    ";

    async fn get(pool: &PgPool, dispersion_id: &str) -> Response {
        let uri = format!("/dispersions/{dispersion_id}/report.csv");
        let req = Request::get(uri).body(Body::empty()).unwrap();
        crate::api::router(pool.clone()).oneshot(req).await.unwrap()
    }

    fn header(res: &Response, name: &str) -> String {
        res.headers()[name].to_str().unwrap().to_string()
    }

    async fn text(res: Response) -> String {
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    /// Sum of the `monto` column, in centavos.
    fn sum(csv: &str) -> i64 {
        csv.lines()
            .skip(1)
            .map(|line| {
                let monto = line.rsplit(',').nth(2).unwrap();
                match monto.strip_prefix('-') {
                    Some(abs) => -parse_monto(abs).unwrap(),
                    None => parse_monto(monto).unwrap(),
                }
            })
            .sum()
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn report_has_rows_of_the_dispersion_and_of_the_absorbed_ones(pool: PgPool) {
        sqlx::raw_sql(DATA).execute(&pool).await.unwrap();

        let res = get(&pool, "dsp_2").await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(header(&res, "content-type"), "text/csv; charset=utf-8");
        assert_eq!(header(&res, "x-dispersion-monto"), "11.75");
        assert_eq!(header(&res, "x-dispersion-transacciones"), "4");
        let csv = text(res).await;
        assert_eq!(
            csv,
            "transaction_id,tipo,monto,fecha_creacion,fecha_disponibilidad\n\
             txn_b,cargo,2.50,2026-11-30T18:00:00-06:00,2026-12-01\n\
             \"txn,\"\"e\"\"\",devolucion,-0.25,2026-12-01T10:00:00-06:00,2026-12-01\n\
             txn_a,cargo,10.00,2026-12-01T14:32:10.123-06:00,2026-12-02\n\
             txn_d,contracargo,-0.50,2026-12-01T10:00:00-06:00,2026-11-30\n"
        );
        assert_eq!(sum(&csv), 1175);

        // An absorbed dispersion still shows its own rows and its own monto.
        let res = get(&pool, "dsp_1").await;
        assert_eq!(header(&res, "x-dispersion-monto"), "2.25");
        let csv = text(res).await;
        assert_eq!(csv.lines().count(), 3);
        assert_eq!(sum(&csv), 225);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn report_of_a_projected_dispersion_is_a_snapshot(pool: PgPool) {
        sqlx::raw_sql(DATA).execute(&pool).await.unwrap();

        let res = get(&pool, "dsp_3").await;
        // A new transaction commits after the headers are sent and before the body is read.
        sqlx::raw_sql(
            "INSERT INTO transactions (transaction_id, company_id, tipo, monto, estado,
                 fecha_creacion, fecha_disponibilidad, fecha_dispersion)
             VALUES ('txn_h', 'cmp_1', 'cargo', 1, 'aplicada', now(), '2026-12-03', '2026-12-03');
             UPDATE dispersions SET monto = monto + 1, transacciones = transacciones + 1
             WHERE dispersion_id = 'dsp_3';",
        )
        .execute(&pool)
        .await
        .unwrap();

        assert_eq!(header(&res, "x-dispersion-monto"), "9.99");
        let csv = text(res).await;
        assert!(!csv.contains("txn_h"), "{csv}");
        assert_eq!(sum(&csv), 999);

        let csv = text(get(&pool, "dsp_3").await).await;
        assert!(csv.contains("txn_h"), "{csv}");
        assert_eq!(sum(&csv), 1000);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn report_streams_in_chunks_of_1000_rows(pool: PgPool) {
        sqlx::raw_sql(
            "INSERT INTO balances (company_id) VALUES ('cmp_1');
             INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones)
             VALUES ('dsp_1', 'cmp_1', '2026-12-01', 2500, 2500);
             INSERT INTO transactions (transaction_id, company_id, tipo, monto, estado,
                 fecha_creacion, fecha_disponibilidad, fecha_dispersion)
             SELECT 'txn_' || i, 'cmp_1', CASE WHEN i % 2 = 0 THEN 'contracargo' ELSE 'cargo' END,
                 CASE WHEN i % 2 = 0 THEN 1 ELSE 3 END, 'aplicada', now(), '2026-12-01', '2026-12-01'
             FROM generate_series(1, 2500) i;",
        )
        .execute(&pool)
        .await
        .unwrap();

        let res = get(&pool, "dsp_1").await;
        assert_eq!(header(&res, "x-dispersion-monto"), "25.00");
        let mut chunks = Vec::new();
        let mut body = res.into_body().into_data_stream();
        while let Some(chunk) = body.next().await {
            chunks.push(String::from_utf8(chunk.unwrap().to_vec()).unwrap());
        }
        let lines: Vec<usize> = chunks.iter().map(|c| c.lines().count()).collect();
        assert_eq!(lines, [1, 1000, 1000, 500]);
        assert_eq!(sum(&chunks.concat()), 2500); // 1250 cargos of 0.03, 1250 contracargos of 0.01
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn report_of_an_unknown_dispersion_is_404(pool: PgPool) {
        let res = get(&pool, "dsp_x").await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(text(res).await, r#"{"error":"dispersion_no_encontrada"}"#);
    }
}
