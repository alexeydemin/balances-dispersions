//! Payout loop: freeze, send, check, money back (DESIGN.md section 5.2).
//!
//! Two loops run every minute: `send` takes the due money of each company from its balance and
//! sends it, `check` asks the payments API about every sent payout. Every change of money or
//! `estado` is one DB transaction that first locks the balance row of the company and reads the
//! clock after the lock. A result is applied only while the dispersion is still `enviada` with the
//! same `intentos`, so a late or repeated answer changes nothing. Several instances may run the loops.

use crate::clients::{
    ApiError, BankAccounts, CuentaBancaria, Payments, PayoutEstado, PayoutRequest,
};
use crate::domain::{TZ, payout_day};
use chrono::{DateTime, Days, TimeZone, Utc};
use futures_util::StreamExt;
use sqlx::{PgConnection, PgPool, types::Json};
use std::{future::Future, time::Duration};

/// Companies (in `send`) or payouts (in `check`) handled at the same time.
const PARALLEL: usize = 16;

/// Runs both loops until the process stops.
pub async fn run(pool: &PgPool, bank: &impl BankAccounts, pay: &impl Payments) {
    // Two loops, so a slow bank accounts API never delays the check of sent payouts.
    tokio::join!(
        every_minute("send", || send(pool, bank, pay, &Utc::now)),
        every_minute("check", || check(pool, pay, &Utc::now)),
    );
}

/// Runs `pass` now and then every minute. A missed 01:00 or a restart needs nothing special:
/// the next pass does the work.
async fn every_minute<F>(name: &str, mut pass: impl FnMut() -> F)
where
    F: Future<Output = Result<(), sqlx::Error>>,
{
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        if let Err(e) = pass().await {
            eprintln!("payouts: {name}: {e}");
        }
    }
}

/// Rows that `send` takes: due `proyectada` (`$1` = P, the next payout day) and `fallida` whose
/// last attempt was before the last 01:00 (`$2`).
macro_rules! ready {
    () => {
        "(estado = 'proyectada' AND fecha < $1 OR estado = 'fallida' AND enviada_en < $2)"
    };
}

async fn send(
    pool: &PgPool,
    bank: &impl BankAccounts,
    pay: &impl Payments,
    clock: &(impl Fn() -> DateTime<Utc> + Sync),
) -> Result<(), sqlx::Error> {
    let now = clock();
    let companies: Vec<String> = sqlx::query_scalar(concat!(
        "SELECT company_id FROM dispersions WHERE ",
        ready!(),
        " GROUP BY company_id HAVING bool_or(estado = 'fallida') OR sum(monto) > 0"
    ))
    .bind(payout_day(now))
    .bind(last_payout_time(now))
    .fetch_all(pool)
    .await?;
    futures_util::stream::iter(companies)
        .for_each_concurrent(PARALLEL, |company| async move {
            if let Err(e) = send_company(pool, bank, pay, clock, &company).await {
                eprintln!("payouts: send {company}: {e}");
            }
        })
        .await;
    Ok(())
}

async fn send_company(
    pool: &PgPool,
    bank: &impl BankAccounts,
    pay: &impl Payments,
    clock: &(impl Fn() -> DateTime<Utc> + Sync),
    company: &str,
) -> Result<(), sqlx::Error> {
    let cuenta = match bank_account(bank, company).await {
        Ok(Some(cuenta)) => cuenta,
        Ok(None) => return not_sent(pool, clock, company, "cuenta bancaria: no encontrada").await,
        Err(e) => return not_sent(pool, clock, company, &format!("cuenta bancaria: {e}")).await,
    };
    for d in freeze(pool, clock, company, &cuenta).await? {
        post(pool, pay, clock, &d).await?;
    }
    Ok(())
}

/// `GET` the bank account, up to 3 tries. `Ok(None)`: the company has no account.
async fn bank_account(
    bank: &impl BankAccounts,
    company: &str,
) -> Result<Option<CuentaBancaria>, ApiError> {
    let mut tries = 1;
    loop {
        match bank.bank_account(company).await {
            Err(e) if tries < 3 => {
                eprintln!("payouts: bank account of {company}, try {tries}: {e}");
                tries += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            answer => return answer,
        }
    }
}

/// Locks the balance row of the company. Every change of money or `estado` takes this lock first,
/// in the same order as the transaction intake (balance, then dispersions): no deadlock.
async fn lock(tx: &mut PgConnection, company: &str) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT 1 FROM balances WHERE company_id = $1 FOR UPDATE")
        .bind(company)
        .execute(tx)
        .await?;
    Ok(())
}

/// Not sent in this pass: the reason goes to `ultimo_error`, no money is taken.
async fn not_sent(
    pool: &PgPool,
    clock: &(impl Fn() -> DateTime<Utc> + Sync),
    company: &str,
    reason: &str,
) -> Result<(), sqlx::Error> {
    eprintln!("payouts: {company} not sent: {reason}");
    let mut tx = pool.begin().await?;
    lock(&mut tx, company).await?;
    let now = clock();
    sqlx::query(concat!(
        "UPDATE dispersions SET ultimo_error = $4 WHERE company_id = $3 AND ",
        ready!()
    ))
    .bind(payout_day(now))
    .bind(last_payout_time(now))
    .bind(company)
    .bind(reason)
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

/// One attempt of a payout, as stored at freeze. Every retry of the attempt sends the same request.
#[derive(sqlx::FromRow)]
struct Sent {
    dispersion_id: String,
    company_id: String,
    intentos: i32,
    monto: i64,
    cuenta_bancaria: Json<CuentaBancaria>,
}

/// The columns of `Sent`.
macro_rules! sent {
    () => {
        "dispersion_id, company_id, intentos, monto, cuenta_bancaria"
    };
}

impl Sent {
    fn key(&self) -> String {
        format!("{}-{}", self.dispersion_id, self.intentos)
    }

    fn request(&self) -> PayoutRequest {
        PayoutRequest {
            idempotency_key: self.key(),
            company_id: self.company_id.clone(),
            monto: self.monto,
            cuenta_bancaria: self.cuenta_bancaria.0.clone(),
        }
    }
}

/// Freeze: in one DB transaction under the company lock, takes the money of the payouts to send
/// from the balance and returns them.
/// - A `fallida` is sent again on its own, never absorbed.
/// - The newest due `proyectada` takes the older due ones, if their total is above 0. Else nothing
///   changes and they wait for more money.
async fn freeze(
    pool: &PgPool,
    clock: &(impl Fn() -> DateTime<Utc> + Sync),
    company: &str,
    cuenta: &CuentaBancaria,
) -> Result<Vec<Sent>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    lock(&mut tx, company).await?;
    // After the lock: P is the same as the one a transaction written now would use.
    let now = clock();
    let rows: Vec<(String, String, i64, i64)> = sqlx::query_as(concat!(
        "SELECT dispersion_id, estado, monto, transacciones FROM dispersions WHERE company_id = $3 AND ",
        ready!(),
        " ORDER BY fecha"
    ))
    .bind(payout_day(now))
    .bind(last_payout_time(now))
    .bind(company)
    .fetch_all(&mut *tx)
    .await?;
    let (due, fallidas): (Vec<_>, Vec<_>) = rows.into_iter().partition(|r| r.1 == "proyectada");

    let mut to_send: Vec<_> = fallidas
        .into_iter()
        .map(|(id, _, m, t)| (id, m, t))
        .collect();
    // In i128 the order of the rows never overflows, as in domain::saldos.
    let total: i128 = due.iter().map(|r| i128::from(r.2)).sum();
    let total = i64::try_from(total).unwrap_or_else(|_| {
        eprintln!("payouts: {company}: due total {total} does not fit in one payout, not sent");
        0
    });
    if let Some(((newest, ..), older)) = due.split_last().filter(|_| total > 0) {
        let older: Vec<String> = older.iter().map(|r| r.0.clone()).collect();
        sqlx::query(
            "UPDATE dispersions SET estado = 'absorbida', absorbida_por = $1
             WHERE dispersion_id = ANY($2)",
        )
        .bind(newest)
        .bind(&older)
        .execute(&mut *tx)
        .await?;
        to_send.push((newest.clone(), total, due.iter().map(|r| r.3).sum()));
    }

    let mut sent = Vec::new();
    for (id, monto, transacciones) in to_send {
        // A new attempt goes to the account of now: the last one may have failed because of it.
        let d: Sent = sqlx::query_as(concat!(
            "UPDATE dispersions SET estado = 'enviada', monto = $2, transacciones = $3,
               intentos = intentos + 1, cuenta_bancaria = $4, enviada_en = $5,
               resuelta_en = NULL, payout_id = NULL, ultimo_error = NULL
             WHERE dispersion_id = $1 RETURNING ",
            sent!()
        ))
        .bind(&id)
        .bind(monto)
        .bind(transacciones)
        .bind(Json(cuenta))
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query("UPDATE balances SET saldo_total = saldo_total - $2 WHERE company_id = $1")
            .bind(company)
            .bind(monto)
            .execute(&mut *tx)
            .await?;
        sent.push(d);
    }
    tx.commit().await?;
    Ok(sent)
}

/// `POST /payouts` for one attempt. Only `ok` changes the `estado` here: any other answer is
/// decided by `GET` in `check`, so money goes back only when `GET` says `error`.
async fn post(
    pool: &PgPool,
    pay: &impl Payments,
    clock: &(impl Fn() -> DateTime<Utc> + Sync),
    d: &Sent,
) -> Result<(), sqlx::Error> {
    let answer = match pay.post_payout(&d.request()).await {
        Ok(answer) => answer,
        Err(e) => {
            eprintln!("payouts: POST {}: {e}", d.key());
            return Ok(());
        }
    };
    // Without a motivo, `finish` writes 'error' when GET confirms the refusal.
    let motivo = answer
        .motivo
        .filter(|_| answer.estado == PayoutEstado::Error);
    // Keep what the answer says about this attempt, also if `check` already resolved it:
    // a payout_id to match the payment, the reason of a refusal. Money and estado stay.
    sqlx::query(
        "UPDATE dispersions SET payout_id = coalesce($3, payout_id),
           ultimo_error = coalesce($4, ultimo_error)
         WHERE dispersion_id = $1 AND intentos = $2",
    )
    .bind(&d.dispersion_id)
    .bind(d.intentos)
    .bind(answer.payout_id)
    .bind(motivo)
    .execute(pool)
    .await?;
    if answer.estado == PayoutEstado::Ok {
        finish(pool, clock, d, "pagada").await?;
    }
    Ok(())
}

/// Asks the payments API about every `enviada` dispersion.
async fn check(
    pool: &PgPool,
    pay: &impl Payments,
    clock: &(impl Fn() -> DateTime<Utc> + Sync),
) -> Result<(), sqlx::Error> {
    let sent: Vec<Sent> = sqlx::query_as(concat!(
        "SELECT ",
        sent!(),
        " FROM dispersions WHERE estado = 'enviada'"
    ))
    .fetch_all(pool)
    .await?;
    futures_util::stream::iter(sent)
        .for_each_concurrent(PARALLEL, |d| async move {
            let done = match pay.get_payout(&d.key()).await {
                Ok(PayoutEstado::Ok) => finish(pool, clock, &d, "pagada").await,
                Ok(PayoutEstado::Error) => finish(pool, clock, &d, "fallida").await,
                // The POST never arrived, or the process stopped before it. Safe: a key pays once.
                Ok(PayoutEstado::NoEncontrado) => post(pool, pay, clock, &d).await,
                Ok(PayoutEstado::EnProceso) => Ok(()),
                Err(e) => {
                    eprintln!("payouts: GET {}: {e}", d.key());
                    Ok(())
                }
            };
            if let Err(e) = done {
                eprintln!("payouts: check {}: {e}", d.key());
            }
        })
        .await;
    Ok(())
}

/// The final result of one attempt: `pagada`, or `fallida` with the money back to the balance.
/// Applied only if the dispersion is still `enviada` with the same `intentos`.
async fn finish(
    pool: &PgPool,
    clock: &(impl Fn() -> DateTime<Utc> + Sync),
    d: &Sent,
    estado: &str,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    lock(&mut tx, &d.company_id).await?;
    let monto: Option<i64> = sqlx::query_scalar(
        "UPDATE dispersions SET estado = $3, resuelta_en = $4,
           ultimo_error = CASE WHEN $3 = 'fallida' THEN coalesce(ultimo_error, 'error') ELSE ultimo_error END
         WHERE dispersion_id = $1 AND estado = 'enviada' AND intentos = $2
         RETURNING monto",
    )
    .bind(&d.dispersion_id)
    .bind(d.intentos)
    .bind(estado)
    .bind(clock())
    .fetch_optional(&mut *tx)
    .await?;
    if let (Some(monto), "fallida") = (monto, estado) {
        sqlx::query("UPDATE balances SET saldo_total = saldo_total + $2 WHERE company_id = $1")
            .bind(&d.company_id)
            .bind(monto)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await
}

/// The last 01:00 Mexico City time at or before `now`. A `fallida` is sent again only if its last
/// attempt was before it: at most one new attempt per payout day.
fn last_payout_time(now: DateTime<Utc>) -> DateTime<Utc> {
    let day = payout_day(now) - Days::new(1);
    let local = day.and_hms_opt(1, 0, 0).expect("a valid time");
    TZ.from_local_datetime(&local)
        .earliest()
        .expect("01:00 exists in Mexico City")
        .with_timezone(&Utc)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clients::PayoutAnswer;
    use crate::clients::fake::{FakeBankAccounts, FakePayments, OnPost};
    use chrono::TimeDelta;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Notify;

    // Mexico City is UTC-6 all year.
    /// 01:00:30 on Dec 23: P is Dec 24, so Dec 23 and older are due.
    const NIGHT: &str = "2026-12-23T07:00:30Z";
    /// 01:00:30 on Dec 24.
    const NEXT_NIGHT: &str = "2026-12-24T07:00:30Z";
    const CLABE: &str = "012180001234567891";

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    /// A clock that always gives this time.
    fn fixed(t: &str) -> impl Fn() -> DateTime<Utc> + Sync {
        let t = utc(t);
        move || t
    }

    fn cuenta(clabe: &str) -> CuentaBancaria {
        CuentaBancaria {
            clabe: clabe.into(),
            banco: "BBVA".into(),
            titular: "Comercio Ejemplo SA de CV".into(),
        }
    }

    fn bank() -> FakeBankAccounts {
        let bank = FakeBankAccounts::default();
        bank.add("cmp_1", cuenta(CLABE));
        bank.add("cmp_2", cuenta(CLABE));
        bank
    }

    /// cmp_1 with saldo_total 1050: d22 (300) and d23 (700) are due at NIGHT, d30 (50) is not.
    async fn seed(pool: &PgPool) {
        sqlx::raw_sql(
            "INSERT INTO balances (company_id, saldo_total) VALUES ('cmp_1', 1050);
             INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones) VALUES
               ('d22', 'cmp_1', '2026-12-22', 300, 2),
               ('d23', 'cmp_1', '2026-12-23', 700, 5),
               ('d30', 'cmp_1', '2026-12-30', 50, 1);",
        )
        .execute(pool)
        .await
        .unwrap();
    }

    async fn round(
        pool: &PgPool,
        bank: &impl BankAccounts,
        pay: &impl Payments,
        clock: &(impl Fn() -> DateTime<Utc> + Sync),
    ) {
        send(pool, bank, pay, clock).await.unwrap();
        check(pool, pay, clock).await.unwrap();
    }

    async fn saldo(pool: &PgPool, company: &str) -> i64 {
        sqlx::query_scalar("SELECT saldo_total FROM balances WHERE company_id = $1")
            .bind(company)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// `estado`, `monto`, `transacciones` and `intentos` of a dispersion.
    async fn row(pool: &PgPool, id: &str) -> (String, i64, i64, i32) {
        sqlx::query_as(
            "SELECT estado, monto, transacciones, intentos FROM dispersions WHERE dispersion_id = $1",
        )
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    /// One text column of a dispersion: `payout_id`, `ultimo_error`, `absorbida_por`.
    async fn text(pool: &PgPool, id: &str, column: &str) -> Option<String> {
        let sql = format!("SELECT {column} FROM dispersions WHERE dispersion_id = $1");
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// Key and monto of every payout the payments API stored.
    fn payouts(pay: &FakePayments) -> Vec<(String, i64)> {
        pay.payouts()
            .into_iter()
            .map(|p| (p.request.idempotency_key, p.request.monto))
            .collect()
    }

    fn st(estado: &str, monto: i64, transacciones: i64, intentos: i32) -> (String, i64, i64, i32) {
        (estado.into(), monto, transacciones, intentos)
    }

    #[test]
    fn last_payout_time_is_the_last_01_00_in_mexico_city() {
        let cases = [
            ("2026-12-23T06:59:59Z", "2026-12-22T07:00:00Z"), // 00:59:59: yesterday 01:00
            ("2026-12-23T07:00:00Z", "2026-12-23T07:00:00Z"), // 01:00:00: today 01:00
            ("2026-12-24T05:59:59Z", "2026-12-23T07:00:00Z"), // 23:59:59
            ("2027-01-01T06:30:00Z", "2026-12-31T07:00:00Z"), // end of year
        ];
        for (now, last) in cases {
            let now = utc(now);
            assert_eq!(last_payout_time(now), utc(last), "{now}");
            // The same hour as payout_day: P changes exactly at this moment.
            let last = last_payout_time(now);
            assert_eq!(payout_day(last), payout_day(now));
            assert_eq!(
                payout_day(last - TimeDelta::milliseconds(1)),
                payout_day(now) - Days::new(1)
            );
        }
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn the_newest_due_dispersion_takes_the_older_ones(pool: PgPool) {
        seed(&pool).await;
        let (bank, pay, at) = (bank(), FakePayments::default(), fixed(NIGHT));
        round(&pool, &bank, &pay, &at).await;

        assert_eq!(payouts(&pay), [("d23-1".into(), 1000)]);
        assert_eq!(row(&pool, "d22").await, st("absorbida", 300, 2, 0));
        assert_eq!(
            text(&pool, "d22", "absorbida_por").await.as_deref(),
            Some("d23")
        );
        assert_eq!(row(&pool, "d23").await, st("pagada", 1000, 7, 1));
        assert_eq!(
            text(&pool, "d23", "payout_id").await.as_deref(),
            Some("po_0")
        );
        assert_eq!(row(&pool, "d30").await, st("proyectada", 50, 1, 0));
        assert_eq!(saldo(&pool, "cmp_1").await, 50);

        // The next pass changes nothing.
        round(&pool, &bank, &pay, &at).await;
        assert_eq!(payouts(&pay).len(), 1);
        assert_eq!(saldo(&pool, "cmp_1").await, 50);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn a_stop_between_freeze_and_post_is_sent_once_by_check(pool: PgPool) {
        seed(&pool).await;
        let (pay, at) = (FakePayments::default(), fixed(NIGHT));
        // The process stops after the freeze, before the POST.
        let sent = freeze(&pool, &at, "cmp_1", &cuenta(CLABE)).await.unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(row(&pool, "d23").await, st("enviada", 1000, 7, 1));
        assert_eq!(saldo(&pool, "cmp_1").await, 50);
        assert!(payouts(&pay).is_empty());

        // GET says no_encontrado: the same key is sent.
        check(&pool, &pay, &at).await.unwrap();
        assert_eq!(payouts(&pay), [("d23-1".into(), 1000)]);
        assert_eq!(row(&pool, "d23").await.0, "pagada");
        assert_eq!(saldo(&pool, "cmp_1").await, 50);
    }

    /// One POST that fails as `first`: the payout is still paid exactly once.
    async fn paid_once_after(pool: PgPool, first: OnPost) {
        seed(&pool).await;
        let (bank, pay, at) = (bank(), FakePayments::default(), fixed(NIGHT));
        pay.on_next_posts([first]);
        round(&pool, &bank, &pay, &at).await;
        assert_eq!(payouts(&pay), [("d23-1".into(), 1000)]);
        assert_eq!(row(&pool, "d23").await.0, "pagada");
        assert_eq!(saldo(&pool, "cmp_1").await, 50);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn post_timeout_then_no_encontrado_sends_the_same_key(pool: PgPool) {
        paid_once_after(pool, OnPost::Fail).await;
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn paid_but_the_answer_is_lost(pool: PgPool) {
        paid_once_after(pool, OnPost::LoseAnswer(PayoutEstado::Ok)).await;
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn en_proceso_waits_for_the_next_pass(pool: PgPool) {
        seed(&pool).await;
        let (bank, pay, at) = (bank(), FakePayments::default(), fixed(NIGHT));
        pay.on_next_posts([OnPost::LoseAnswer(PayoutEstado::EnProceso)]);
        round(&pool, &bank, &pay, &at).await;
        assert_eq!(row(&pool, "d23").await.0, "enviada");
        assert_eq!(saldo(&pool, "cmp_1").await, 50);

        pay.settle("d23-1", PayoutEstado::Ok);
        round(&pool, &bank, &pay, &at).await;
        assert_eq!(row(&pool, "d23").await.0, "pagada");
        assert_eq!(payouts(&pay).len(), 1);
        assert_eq!(saldo(&pool, "cmp_1").await, 50);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn post_error_then_get_fails_keeps_the_money_frozen(pool: PgPool) {
        seed(&pool).await;
        let (bank, pay, at) = (bank(), FakePayments::default(), fixed(NIGHT));
        pay.on_next_posts([OnPost::Answer(PayoutEstado::Error)]);
        pay.fail_next_gets(1);
        round(&pool, &bank, &pay, &at).await;
        // Only GET can say the money goes back: it failed, so the money stays out.
        assert_eq!(row(&pool, "d23").await, st("enviada", 1000, 7, 1));
        assert_eq!(
            text(&pool, "d23", "ultimo_error").await.as_deref(),
            Some("fake: rechazado")
        );
        assert_eq!(saldo(&pool, "cmp_1").await, 50);

        round(&pool, &bank, &pay, &at).await;
        assert_eq!(row(&pool, "d23").await.0, "fallida");
        assert_eq!(
            text(&pool, "d23", "ultimo_error").await.as_deref(),
            Some("fake: rechazado")
        );
        assert_eq!(saldo(&pool, "cmp_1").await, 1050);

        // Not sent again before the next 01:00, and the money comes back only once.
        round(&pool, &bank, &pay, &at).await;
        assert_eq!(payouts(&pay).len(), 1);
        assert_eq!(saldo(&pool, "cmp_1").await, 1050);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn a_late_answer_for_an_old_attempt_changes_nothing(pool: PgPool) {
        seed(&pool).await;
        let at = fixed(NIGHT);
        let old = freeze(&pool, &at, "cmp_1", &cuenta(CLABE))
            .await
            .unwrap()
            .remove(0);
        finish(&pool, &at, &old, "fallida").await.unwrap();
        assert_eq!(saldo(&pool, "cmp_1").await, 1050);

        let next = fixed(NEXT_NIGHT);
        let new = freeze(&pool, &next, "cmp_1", &cuenta(CLABE)).await.unwrap();
        assert_eq!(new[0].key(), "d23-2");
        assert_eq!(saldo(&pool, "cmp_1").await, 50);

        finish(&pool, &next, &old, "pagada").await.unwrap();
        finish(&pool, &next, &old, "fallida").await.unwrap();
        // The POST answer of attempt 1 (refused) arrives now.
        let pay = FakePayments::default();
        pay.on_next_posts([OnPost::Answer(PayoutEstado::Error)]);
        post(&pool, &pay, &next, &old).await.unwrap();
        assert_eq!(row(&pool, "d23").await, st("enviada", 1000, 7, 2));
        assert_eq!(text(&pool, "d23", "payout_id").await, None);
        assert_eq!(text(&pool, "d23", "ultimo_error").await, None);
        assert_eq!(saldo(&pool, "cmp_1").await, 50);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn two_loops_at_the_same_time_pay_once(pool: PgPool) {
        seed(&pool).await;
        let (bank, pay, at) = (bank(), FakePayments::default(), fixed(NIGHT));
        bank.set_delay(Duration::from_millis(20));
        pay.set_delay(Duration::from_millis(20));
        tokio::join!(
            round(&pool, &bank, &pay, &at),
            round(&pool, &bank, &pay, &at)
        );
        assert_eq!(payouts(&pay), [("d23-1".into(), 1000)]);
        assert_eq!(row(&pool, "d23").await.0, "pagada");
        assert_eq!(saldo(&pool, "cmp_1").await, 50);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn two_error_results_at_the_same_time_give_the_money_back_once(pool: PgPool) {
        seed(&pool).await;
        let at = fixed(NIGHT);
        let d = freeze(&pool, &at, "cmp_1", &cuenta(CLABE))
            .await
            .unwrap()
            .remove(0);
        tokio::join!(
            async { finish(&pool, &at, &d, "fallida").await.unwrap() },
            async { finish(&pool, &at, &d, "fallida").await.unwrap() }
        );
        assert_eq!(row(&pool, "d23").await.0, "fallida");
        assert_eq!(saldo(&pool, "cmp_1").await, 1050);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn a_negative_total_waits_for_more_money(pool: PgPool) {
        sqlx::raw_sql(
            "INSERT INTO balances (company_id, saldo_total) VALUES ('cmp_1', 300);
             INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones) VALUES
               ('d22', 'cmp_1', '2026-12-22', -500, 1),
               ('d24', 'cmp_1', '2026-12-24', 800, 2);",
        )
        .execute(&pool)
        .await
        .unwrap();
        let (bank, pay) = (bank(), FakePayments::default());
        round(&pool, &bank, &pay, &fixed(NIGHT)).await;
        assert!(payouts(&pay).is_empty());
        assert_eq!(row(&pool, "d22").await, st("proyectada", -500, 1, 0));
        assert_eq!(saldo(&pool, "cmp_1").await, 300);

        // The next day d24 is due too: it takes the debt of d22.
        round(&pool, &bank, &pay, &fixed(NEXT_NIGHT)).await;
        assert_eq!(payouts(&pay), [("d24-1".into(), 300)]);
        assert_eq!(row(&pool, "d22").await.0, "absorbida");
        assert_eq!(row(&pool, "d24").await, st("pagada", 300, 3, 1));
        assert_eq!(saldo(&pool, "cmp_1").await, 0);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn big_totals_do_not_stop_the_pass(pool: PgPool) {
        // cmp_1: MAX + 1 - 1 fits in i64 only at the end. cmp_2: MAX + 1 does not fit.
        sqlx::raw_sql(
            "INSERT INTO balances (company_id, saldo_total) VALUES
               ('cmp_1', 9223372036854775807), ('cmp_2', 9223372036854775807);
             INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones) VALUES
               ('a21', 'cmp_1', '2026-12-21', 9223372036854775807, 1),
               ('a22', 'cmp_1', '2026-12-22', 1, 1),
               ('a23', 'cmp_1', '2026-12-23', -1, 1),
               ('b22', 'cmp_2', '2026-12-22', 9223372036854775807, 1),
               ('b23', 'cmp_2', '2026-12-23', 1, 1),
               ('b30', 'cmp_2', '2026-12-30', -1, 1);",
        )
        .execute(&pool)
        .await
        .unwrap();
        let (bank, pay) = (bank(), FakePayments::default());
        round(&pool, &bank, &pay, &fixed(NIGHT)).await;
        assert_eq!(payouts(&pay), [("a23-1".into(), i64::MAX)]);
        assert_eq!(saldo(&pool, "cmp_1").await, 0);
        assert_eq!(row(&pool, "b23").await.0, "proyectada");
        assert_eq!(saldo(&pool, "cmp_2").await, i64::MAX);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn no_bank_account_means_not_sent(pool: PgPool) {
        seed(&pool).await;
        let (bank, pay, at) = (
            FakeBankAccounts::default(),
            FakePayments::default(),
            fixed(NIGHT),
        );
        round(&pool, &bank, &pay, &at).await;
        assert!(payouts(&pay).is_empty());
        assert_eq!(row(&pool, "d23").await, st("proyectada", 700, 5, 0));
        let no_account = Some("cuenta bancaria: no encontrada");
        assert_eq!(
            text(&pool, "d22", "ultimo_error").await.as_deref(),
            no_account
        );
        assert_eq!(
            text(&pool, "d23", "ultimo_error").await.as_deref(),
            no_account
        );
        assert_eq!(saldo(&pool, "cmp_1").await, 1050);

        // The API fails 3 times: not sent.
        bank.add("cmp_1", cuenta(CLABE));
        bank.fail_next(3);
        round(&pool, &bank, &pay, &at).await;
        assert!(payouts(&pay).is_empty());
        let failed = Some("cuenta bancaria: fake: no answer");
        assert_eq!(text(&pool, "d23", "ultimo_error").await.as_deref(), failed);
        assert_eq!(saldo(&pool, "cmp_1").await, 1050);

        // It fails 2 times: the third try gets the account.
        bank.fail_next(2);
        round(&pool, &bank, &pay, &at).await;
        assert_eq!(payouts(&pay), [("d23-1".into(), 1000)]);
        assert_eq!(text(&pool, "d23", "ultimo_error").await, None);
        assert_eq!(saldo(&pool, "cmp_1").await, 50);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn a_fallida_is_sent_again_on_its_own_after_the_next_01_00(pool: PgPool) {
        seed(&pool).await;
        let (bank, pay) = (bank(), FakePayments::default());
        pay.on_next_posts([OnPost::Answer(PayoutEstado::Error)]);
        round(&pool, &bank, &pay, &fixed(NIGHT)).await;
        assert_eq!(row(&pool, "d23").await.0, "fallida");
        assert_eq!(saldo(&pool, "cmp_1").await, 1050);

        // Not again on the same payout day: at noon and at 00:59:59.
        for t in ["2026-12-23T18:00:00Z", "2026-12-24T06:59:59Z"] {
            round(&pool, &bank, &pay, &fixed(t)).await;
            assert_eq!(payouts(&pay).len(), 1, "{t}");
        }

        // New money for Dec 24, and a new bank account.
        sqlx::raw_sql(
            "INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones)
               VALUES ('d24', 'cmp_1', '2026-12-24', 40, 1);
             UPDATE balances SET saldo_total = saldo_total + 40 WHERE company_id = 'cmp_1';",
        )
        .execute(&pool)
        .await
        .unwrap();
        bank.add("cmp_1", cuenta("002180000000000001"));

        // After 01:00: the fallida goes with a new key, the new money in its own payout.
        round(&pool, &bank, &pay, &fixed(NEXT_NIGHT)).await;
        assert_eq!(
            payouts(&pay),
            [
                ("d23-1".into(), 1000),
                ("d23-2".into(), 1000),
                ("d24-1".into(), 40)
            ]
        );
        assert_eq!(
            pay.payouts()[1].request.cuenta_bancaria.clabe,
            "002180000000000001"
        );
        assert_eq!(row(&pool, "d23").await, st("pagada", 1000, 7, 2));
        assert_eq!(row(&pool, "d24").await, st("pagada", 40, 1, 1));
        assert_eq!(saldo(&pool, "cmp_1").await, 50);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn the_freeze_reads_the_clock_after_the_lock(pool: PgPool) {
        // cmp_1: +100 due before 01:00, -100 due after it. cmp_2: +100 due before 01:00.
        sqlx::raw_sql(
            "INSERT INTO balances (company_id, saldo_total) VALUES ('cmp_1', 0), ('cmp_2', 100);
             INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones) VALUES
               ('a22', 'cmp_1', '2026-12-22', 100, 1),
               ('a23', 'cmp_1', '2026-12-23', -100, 1),
               ('b22', 'cmp_2', '2026-12-22', 100, 1);",
        )
        .execute(&pool)
        .await
        .unwrap();
        let (bank, pay) = (bank(), FakePayments::default());
        // The pass starts at 00:59:59. The freezes wait for the balance locks, held here until
        // the clock is at 01:00:30.
        let late = AtomicBool::new(false);
        let clock = || {
            utc(if late.load(Ordering::Relaxed) {
                NIGHT
            } else {
                "2026-12-23T06:59:59Z"
            })
        };
        let mut held = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM balances FOR UPDATE")
            .execute(&mut *held)
            .await
            .unwrap();
        let (sent, ()) = tokio::join!(send(&pool, &bank, &pay, &clock), async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            late.store(true, Ordering::Relaxed);
            held.commit().await.unwrap();
        });
        sent.unwrap();

        // cmp_1: at 01:00:30 its due total is 0, nothing is sent.
        assert_eq!(row(&pool, "a22").await.0, "proyectada");
        assert_eq!(saldo(&pool, "cmp_1").await, 0);
        // cmp_2: sent, with the time of the freeze.
        assert_eq!(payouts(&pay), [("b22-1".into(), 100)]);
        let enviada_en: DateTime<Utc> =
            sqlx::query_scalar("SELECT enviada_en FROM dispersions WHERE dispersion_id = 'b22'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(enviada_en, utc(NIGHT));
    }

    /// The attempt is paid or refused, but `check` resolves it before the POST answer arrives.
    async fn late_post_answer(pool: &PgPool, stored: PayoutEstado) -> (FakePayments, Sent) {
        seed(pool).await;
        let (pay, at) = (FakePayments::default(), fixed(NIGHT));
        let d = freeze(pool, &at, "cmp_1", &cuenta(CLABE))
            .await
            .unwrap()
            .remove(0);
        pay.on_next_posts([OnPost::LoseAnswer(stored)]);
        post(pool, &pay, &at, &d).await.unwrap();
        check(pool, &pay, &at).await.unwrap();
        assert_eq!(text(pool, "d23", "payout_id").await, None);
        // The answer of the same POST arrives now.
        post(pool, &pay, &at, &d).await.unwrap();
        assert_eq!(
            text(pool, "d23", "payout_id").await.as_deref(),
            Some("po_0")
        );
        (pay, d)
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn a_late_ok_answer_keeps_its_payout_id(pool: PgPool) {
        let (pay, _) = late_post_answer(&pool, PayoutEstado::Ok).await;
        assert_eq!(row(&pool, "d23").await.0, "pagada");
        assert_eq!(payouts(&pay).len(), 1);
        assert_eq!(saldo(&pool, "cmp_1").await, 50);
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn a_late_error_answer_keeps_its_motivo(pool: PgPool) {
        let (_, d) = late_post_answer(&pool, PayoutEstado::Error).await;
        // One more answer for the same key, this time without a motivo: the reason stays.
        post(&pool, &ErrorWithoutMotivo, &fixed(NIGHT), &d)
            .await
            .unwrap();
        assert_eq!(row(&pool, "d23").await.0, "fallida");
        assert_eq!(
            text(&pool, "d23", "ultimo_error").await.as_deref(),
            Some("fake: rechazado")
        );
        // The money came back once, not again with the late answers.
        assert_eq!(saldo(&pool, "cmp_1").await, 1050);
    }

    /// Answers every call with `error` and no `motivo` (`motivo` is optional in the spec).
    struct ErrorWithoutMotivo;

    impl Payments for ErrorWithoutMotivo {
        async fn post_payout(&self, _: &PayoutRequest) -> Result<PayoutAnswer, ApiError> {
            Ok(PayoutAnswer {
                estado: PayoutEstado::Error,
                payout_id: None,
                motivo: None,
            })
        }

        async fn get_payout(&self, _: &str) -> Result<PayoutEstado, ApiError> {
            Ok(PayoutEstado::Error)
        }
    }

    /// Signals that the bank account call started, then never answers.
    struct Hanging<'a>(&'a Notify);

    impl BankAccounts for Hanging<'_> {
        async fn bank_account(&self, _: &str) -> Result<Option<CuentaBancaria>, ApiError> {
            self.0.notify_one();
            std::future::pending().await
        }
    }

    /// Answers `GET` with `error`, but only after the bank account call started.
    struct ErrorAfterBank<'a>(&'a Notify);

    impl Payments for ErrorAfterBank<'_> {
        async fn post_payout(&self, _: &PayoutRequest) -> Result<PayoutAnswer, ApiError> {
            unreachable!("nothing is sent: the bank account call never ends")
        }

        async fn get_payout(&self, _: &str) -> Result<PayoutEstado, ApiError> {
            self.0.notified().await;
            Ok(PayoutEstado::Error)
        }
    }

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn run_checks_sent_payouts_while_a_bank_account_call_hangs(pool: PgPool) {
        // Dates in the past: due with the real clock of `run`.
        sqlx::raw_sql(
            r#"INSERT INTO balances (company_id, saldo_total) VALUES ('cmp_1', 100), ('cmp_2', 0);
               INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones)
                 VALUES ('a', 'cmp_1', '2026-01-01', 100, 1);
               INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones,
                 estado, intentos, cuenta_bancaria, enviada_en)
                 VALUES ('b', 'cmp_2', '2026-01-01', 500, 1, 'enviada', 1,
                   '{"clabe": "1", "banco": "B", "titular": "T"}', now());"#,
        )
        .execute(&pool)
        .await
        .unwrap();
        let started = Notify::new();
        let (bank, pay) = (Hanging(&started), ErrorAfterBank(&started));
        let money_back = async {
            while saldo(&pool, "cmp_2").await != 500 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            _ = run(&pool, &bank, &pay) => unreachable!(),
            back = tokio::time::timeout(Duration::from_secs(2), money_back) => {
                back.expect("check gives the money back while the bank account call hangs");
            }
        }
        assert_eq!(row(&pool, "b").await.0, "fallida");
    }
}
