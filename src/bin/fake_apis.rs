//! Fake bank accounts API and payments API for the demo in docker compose (README.md).
//! Paths and bodies as in the spec and in `src/clients.rs`. Payouts are kept in memory.
//!
//! - Every company has a bank account.
//! - Every payout is paid (`estado: ok`), except for the company `cmp_error`: its payouts answer
//!   `estado: error`, so the demo shows the money going back to the balance.

use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

const ERROR_COMPANY: &str = "cmp_error";

/// `idempotency_key` → the answer of the first `POST /payouts` with it.
type Payouts = Arc<Mutex<HashMap<String, Value>>>;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind("0.0.0.0:9000").await?;
    println!("fake APIs on {}", listener.local_addr()?);
    axum::serve(listener, router()).await
}

fn router() -> Router {
    Router::new()
        .route("/companies/{company_id}/bank-account", get(bank_account))
        .route("/payouts", post(post_payout))
        .route("/payouts/{key}", get(get_payout))
        .with_state(Payouts::default())
}

async fn bank_account(Path(company_id): Path<String>) -> Json<Value> {
    Json(json!({
        "company_id": company_id,
        "clabe": "012180001234567891",
        "banco": "BBVA",
        "titular": "Comercio Ejemplo SA de CV",
        "actualizada_en": "2026-11-15T10:00:00-06:00",
    }))
}

#[derive(Deserialize)]
struct PayoutBody {
    idempotency_key: String,
    company_id: String,
    monto: Box<RawValue>,
}

/// A known key pays nothing new and gets the first answer again.
async fn post_payout(State(payouts): State<Payouts>, Json(p): Json<PayoutBody>) -> Json<Value> {
    let mut payouts = payouts.lock().unwrap();
    let payout_id = format!("po_{}", payouts.len() + 1);
    let answer = payouts.entry(p.idempotency_key.clone()).or_insert_with(|| {
        if p.company_id == ERROR_COMPANY {
            json!({"payout_id": payout_id, "estado": "error", "motivo": "fake: cuenta bloqueada"})
        } else {
            json!({"payout_id": payout_id, "estado": "ok", "motivo": null})
        }
    });
    println!(
        "POST /payouts {} {} monto {}: {}",
        p.idempotency_key, p.company_id, p.monto, answer["estado"]
    );
    Json(answer.clone())
}

async fn get_payout(State(payouts): State<Payouts>, Path(key): Path<String>) -> Json<Value> {
    let estado = payouts
        .lock()
        .unwrap()
        .get(&key)
        .map_or(json!("no_encontrado"), |a| a["estado"].clone());
    Json(json!({ "estado": estado }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use balances::clients::{BankAccounts, Http, Payments, PayoutEstado, PayoutRequest};
    use std::time::Duration;

    /// The service's own HTTP clients understand the fake APIs.
    #[tokio::test]
    async fn the_clients_understand_the_fake_apis() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router()).await.unwrap() });
        let api = Http::new(&url, Duration::from_secs(5)).unwrap();

        let cuenta = api.bank_account("cmp_1").await.unwrap().unwrap();
        assert_eq!(cuenta.banco, "BBVA");
        let request = |key: &str, company_id: &str| PayoutRequest {
            idempotency_key: key.into(),
            company_id: company_id.into(),
            monto: 800_000,
            cuenta_bancaria: cuenta.clone(),
        };

        assert_eq!(api.get_payout("k1").await, Ok(PayoutEstado::NoEncontrado));
        let first = api.post_payout(&request("k1", "cmp_1")).await.unwrap();
        assert_eq!(first.estado, PayoutEstado::Ok);
        assert_eq!(api.post_payout(&request("k1", "cmp_1")).await, Ok(first));
        assert_eq!(api.get_payout("k1").await, Ok(PayoutEstado::Ok));

        let refused = api
            .post_payout(&request("k2", ERROR_COMPANY))
            .await
            .unwrap();
        assert_eq!(refused.estado, PayoutEstado::Error);
        assert_eq!(refused.motivo.as_deref(), Some("fake: cuenta bloqueada"));
        assert_eq!(api.get_payout("k2").await, Ok(PayoutEstado::Error));
    }
}
