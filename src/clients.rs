//! Clients for the bank accounts API and the payments API, and fakes for tests.
//!
//! Every answer that is not a known result is an `Err`: timeout, connection error,
//! unexpected HTTP status, bad JSON. For the payout loop `Err` means "unknown, try again
//! in the next round" (DESIGN.md section 5.2).

use reqwest::StatusCode;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::value::RawValue;
use std::{fmt, future::Future, time::Duration};

/// Bank account of a company: the answer of `GET /companies/{company_id}/bank-account`
/// (other fields are ignored) and the `cuenta_bancaria` of `POST /payouts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CuentaBancaria {
    pub clabe: String,
    pub banco: String,
    pub titular: String,
}

/// One `POST /payouts`. `moneda` is always `MXN`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PayoutRequest {
    pub idempotency_key: String,
    pub company_id: String,
    /// Centavos. Sent as pesos with 2 decimals.
    pub monto: i64,
    pub cuenta_bancaria: CuentaBancaria,
}

/// `estado` of a payout in the payments API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayoutEstado {
    Ok,
    Error,
    EnProceso,
    NoEncontrado,
}

/// Answer of `POST /payouts`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PayoutAnswer {
    pub estado: PayoutEstado,
    pub payout_id: Option<String>,
    pub motivo: Option<String>,
}

/// The call has no known result. The text is for `ultimo_error`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError(pub String);

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ApiError {}

pub trait BankAccounts: Send + Sync {
    /// `GET /companies/{company_id}/bank-account`. `Ok(None)`: 404, the company has no account.
    fn bank_account(
        &self,
        company_id: &str,
    ) -> impl Future<Output = Result<Option<CuentaBancaria>, ApiError>> + Send;
}

pub trait Payments: Send + Sync {
    /// `POST /payouts`. The same `idempotency_key` never pays twice.
    fn post_payout(
        &self,
        req: &PayoutRequest,
    ) -> impl Future<Output = Result<PayoutAnswer, ApiError>> + Send;

    /// `GET /payouts/{idempotency_key}`.
    fn get_payout(&self, key: &str) -> impl Future<Output = Result<PayoutEstado, ApiError>> + Send;
}

/// HTTP client for one API: make one for the bank accounts API and one for the payments API.
#[derive(Debug, Clone)]
pub struct Http {
    client: reqwest::Client,
    base: reqwest::Url,
}

impl Http {
    /// A call that takes longer than `timeout` fails with "timeout".
    pub fn new(base_url: &str, timeout: Duration) -> Result<Self, ApiError> {
        let base = reqwest::Url::parse(base_url)
            .map_err(|e| ApiError(format!("bad URL {base_url}: {e}")))?;
        // ponytail: no TLS, the APIs are simulated here. For https enable the reqwest
        // `rustls` feature and add CA certificates to the image.
        if base.scheme() != "http" {
            return Err(ApiError(format!("only http:// URLs: {base_url}")));
        }
        // A redirect could answer with the estado of another payout: treat it as unknown.
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(net)?;
        Ok(Self { client, base })
    }

    /// The base URL plus the path segments, each one escaped.
    fn url(&self, segments: &[&str]) -> reqwest::Url {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("an http URL has a path")
            .pop_if_empty()
            .extend(segments);
        url
    }
}

impl BankAccounts for Http {
    async fn bank_account(&self, company_id: &str) -> Result<Option<CuentaBancaria>, ApiError> {
        let url = self.url(&["companies", company_id, "bank-account"]);
        let resp = self.client.get(url).send().await.map_err(net)?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        json(resp).await.map(Some)
    }
}

impl Payments for Http {
    async fn post_payout(&self, req: &PayoutRequest) -> Result<PayoutAnswer, ApiError> {
        let body = PostBody {
            idempotency_key: &req.idempotency_key,
            company_id: &req.company_id,
            monto: pesos(req.monto),
            moneda: "MXN",
            cuenta_bancaria: &req.cuenta_bancaria,
        };
        let resp = self
            .client
            .post(self.url(&["payouts"]))
            .json(&body)
            .send()
            .await
            .map_err(net)?;
        json(resp).await
    }

    async fn get_payout(&self, key: &str) -> Result<PayoutEstado, ApiError> {
        #[derive(Deserialize)]
        struct Answer {
            estado: PayoutEstado,
        }
        let resp = self
            .client
            .get(self.url(&["payouts", key]))
            .send()
            .await
            .map_err(net)?;
        // Safe: the loop then sends the same key again, and a key never pays twice.
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(PayoutEstado::NoEncontrado);
        }
        json::<Answer>(resp).await.map(|a| a.estado)
    }
}

/// Body of `POST /payouts`, field by field as in the spec.
#[derive(Serialize)]
struct PostBody<'a> {
    idempotency_key: &'a str,
    company_id: &'a str,
    monto: Box<RawValue>,
    moneda: &'static str,
    cuenta_bancaria: &'a CuentaBancaria,
}

/// Centavos as a JSON number in pesos with 2 decimals: 800000 is `8000.00`. No floating point.
fn pesos(centavos: i64) -> Box<RawValue> {
    let sign = if centavos < 0 { "-" } else { "" };
    let c = centavos.unsigned_abs();
    RawValue::from_string(format!("{sign}{}.{:02}", c / 100, c % 100)).expect("a JSON number")
}

/// The body of a 2xx answer as `T`. Any other status is an error.
async fn json<T: DeserializeOwned>(resp: reqwest::Response) -> Result<T, ApiError> {
    let status = resp.status();
    let text = resp.text().await.map_err(net)?;
    if !status.is_success() {
        let text: String = text.chars().take(200).collect();
        return Err(ApiError(format!("HTTP {status}: {text}")));
    }
    serde_json::from_str(&text).map_err(|e| ApiError(format!("bad answer ({e}): {text}")))
}

fn net(e: reqwest::Error) -> ApiError {
    ApiError(if e.is_timeout() {
        "timeout".into()
    } else {
        e.to_string()
    })
}

/// Fakes for tests. How to play each failure the payout loop must handle:
///
/// | Failure | How |
/// |---|---|
/// | no bank account (404) | `FakeBankAccounts` without `add` for the company |
/// | bank accounts API fails or does not answer | `FakeBankAccounts::fail_next` |
/// | slow answer | `set_delay` |
/// | `POST` never reaches the API (timeout, 5xx) | `OnPost::Fail`; then `GET` answers `no_encontrado` |
/// | paid, but the answer is lost (timeout) | `OnPost::LoseAnswer(PayoutEstado::Ok)` |
/// | `estado: error` | `OnPost::Answer(PayoutEstado::Error)` |
/// | `en_proceso` | `OnPost::LoseAnswer(PayoutEstado::EnProceso)`, later `FakePayments::settle` |
/// | `GET` fails or does not answer | `FakePayments::fail_next_gets` |
/// | one key is paid only once | always: a `POST` with a known key answers what is stored |
pub mod fake {
    use super::*;
    use std::collections::{HashMap, VecDeque};
    use std::sync::Mutex;

    /// Fake bank accounts API.
    #[derive(Default)]
    pub struct FakeBankAccounts(Mutex<BankState>);

    #[derive(Default)]
    struct BankState {
        accounts: HashMap<String, CuentaBancaria>,
        fail_next: usize,
        delay: Duration,
    }

    impl FakeBankAccounts {
        pub fn add(&self, company_id: &str, cuenta: CuentaBancaria) {
            self.0
                .lock()
                .unwrap()
                .accounts
                .insert(company_id.into(), cuenta);
        }

        /// The next `n` calls fail, like a timeout or an HTTP 500.
        pub fn fail_next(&self, n: usize) {
            self.0.lock().unwrap().fail_next = n;
        }

        /// Every call waits this long before it answers.
        pub fn set_delay(&self, delay: Duration) {
            self.0.lock().unwrap().delay = delay;
        }
    }

    impl BankAccounts for FakeBankAccounts {
        async fn bank_account(&self, company_id: &str) -> Result<Option<CuentaBancaria>, ApiError> {
            let delay = self.0.lock().unwrap().delay;
            tokio::time::sleep(delay).await;
            let mut s = self.0.lock().unwrap();
            if s.fail_next > 0 {
                s.fail_next -= 1;
                return Err(ApiError("fake: no answer".into()));
            }
            Ok(s.accounts.get(company_id).cloned())
        }
    }

    /// What the fake payments API does with one `POST /payouts`.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum OnPost {
        /// Store the payout with this estado and answer it. The default is `Answer(Ok)`.
        Answer(PayoutEstado),
        /// Store the payout with this estado, but the answer is lost: the caller gets `Err`.
        LoseAnswer(PayoutEstado),
        /// The request does not reach the API: the caller gets `Err`, nothing is stored.
        Fail,
    }

    /// A payout the fake payments API stored. `estado` `Ok` means the money was sent.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct StoredPayout {
        pub request: PayoutRequest,
        pub estado: PayoutEstado,
    }

    /// Fake payments API. A key is stored once: a `POST` with a known key changes nothing
    /// and answers what is stored. A `GET` of an unknown key answers `no_encontrado`.
    #[derive(Default)]
    pub struct FakePayments(Mutex<PayState>);

    #[derive(Default)]
    struct PayState {
        payouts: Vec<StoredPayout>,
        on_post: VecDeque<OnPost>,
        fail_gets: usize,
        delay: Duration,
    }

    impl FakePayments {
        /// What the next `POST`s do, in order. After them, `OnPost::Answer(Ok)`.
        pub fn on_next_posts(&self, steps: impl IntoIterator<Item = OnPost>) {
            self.0.lock().unwrap().on_post.extend(steps);
        }

        /// The next `n` `GET`s fail, like a timeout or an HTTP 500.
        pub fn fail_next_gets(&self, n: usize) {
            self.0.lock().unwrap().fail_gets = n;
        }

        /// Every call waits this long before the API does anything.
        pub fn set_delay(&self, delay: Duration) {
            self.0.lock().unwrap().delay = delay;
        }

        /// Changes the estado of a stored payout, for example from `en_proceso` to `ok`.
        pub fn settle(&self, key: &str, estado: PayoutEstado) {
            let mut s = self.0.lock().unwrap();
            let p = s
                .payouts
                .iter_mut()
                .find(|p| p.request.idempotency_key == key);
            p.expect("no payout with this key").estado = estado;
        }

        /// Every stored payout, in the order of the first `POST`.
        pub fn payouts(&self) -> Vec<StoredPayout> {
            self.0.lock().unwrap().payouts.clone()
        }
    }

    impl Payments for FakePayments {
        async fn post_payout(&self, req: &PayoutRequest) -> Result<PayoutAnswer, ApiError> {
            let delay = self.0.lock().unwrap().delay;
            tokio::time::sleep(delay).await;
            let mut s = self.0.lock().unwrap();
            let step = s
                .on_post
                .pop_front()
                .unwrap_or(OnPost::Answer(PayoutEstado::Ok));
            let (OnPost::Answer(estado) | OnPost::LoseAnswer(estado)) = step else {
                return Err(ApiError("fake: no answer".into()));
            };
            let key = &req.idempotency_key;
            let i = match s
                .payouts
                .iter()
                .position(|p| p.request.idempotency_key == *key)
            {
                Some(i) => {
                    assert_eq!(
                        s.payouts[i].request, *req,
                        "same idempotency_key, other request"
                    );
                    i
                }
                None => {
                    s.payouts.push(StoredPayout {
                        request: req.clone(),
                        estado,
                    });
                    s.payouts.len() - 1
                }
            };
            if let OnPost::LoseAnswer(_) = step {
                return Err(ApiError("fake: timeout".into()));
            }
            let estado = s.payouts[i].estado;
            Ok(PayoutAnswer {
                estado,
                payout_id: Some(format!("po_{i}")),
                motivo: (estado == PayoutEstado::Error).then(|| "fake: rechazado".into()),
            })
        }

        async fn get_payout(&self, key: &str) -> Result<PayoutEstado, ApiError> {
            let delay = self.0.lock().unwrap().delay;
            tokio::time::sleep(delay).await;
            let mut s = self.0.lock().unwrap();
            if s.fail_gets > 0 {
                s.fail_gets -= 1;
                return Err(ApiError("fake: no answer".into()));
            }
            let p = s.payouts.iter().find(|p| p.request.idempotency_key == key);
            Ok(p.map_or(PayoutEstado::NoEncontrado, |p| p.estado))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fake::*;
    use super::*;
    use axum::{
        Router,
        extract::Path,
        response::{IntoResponse, Redirect},
        routing::get,
    };
    use std::time::Instant;

    fn cuenta() -> CuentaBancaria {
        CuentaBancaria {
            clabe: "012180001234567891".into(),
            banco: "BBVA".into(),
            titular: "Comercio Ejemplo SA de CV".into(),
        }
    }

    fn request(key: &str) -> PayoutRequest {
        PayoutRequest {
            idempotency_key: key.into(),
            company_id: "cmp_123".into(),
            monto: 800_000,
            cuenta_bancaria: cuenta(),
        }
    }

    /// A local HTTP server: the answer depends on the id in the path.
    async fn server() -> Http {
        let app = Router::new()
            .route(
                "/companies/{id}/bank-account",
                get(|Path(id): Path<String>| async move {
                    match id.as_str() {
                        "cmp_123" => (StatusCode::OK, r#"{"company_id":"cmp_123","clabe":"012180001234567891","banco":"BBVA","titular":"Comercio Ejemplo SA de CV","actualizada_en":"2026-11-15T10:00:00-06:00"}"#),
                        "cmp_none" => (StatusCode::NOT_FOUND, ""),
                        "cmp_slow" => {
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            (StatusCode::OK, "")
                        }
                        _ => (StatusCode::INTERNAL_SERVER_ERROR, "boom"),
                    }
                }),
            )
            // Sends the body back in `motivo`, so the test can check it as text.
            .route(
                "/payouts",
                axum::routing::post(|body: String| async move {
                    serde_json::json!({"payout_id": "po_1", "estado": "ok", "motivo": body})
                        .to_string()
                }),
            )
            .route(
                "/payouts/{key}",
                get(|Path(key): Path<String>| async move {
                    match key.as_str() {
                        "k_proceso" => (StatusCode::OK, r#"{"estado":"en_proceso"}"#).into_response(),
                        "k_unknown" => StatusCode::NOT_FOUND.into_response(),
                        "k_weird" => (StatusCode::OK, r#"{"estado":"pendiente"}"#).into_response(),
                        "k_moved" => Redirect::to("/payouts/k_proceso").into_response(),
                        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Http::new(&url, Duration::from_millis(300)).unwrap()
    }

    #[tokio::test]
    async fn http_bank_account() {
        let api = server().await;
        assert_eq!(api.bank_account("cmp_123").await, Ok(Some(cuenta())));
        assert_eq!(api.bank_account("cmp_none").await, Ok(None));
        assert_eq!(
            api.bank_account("cmp_down").await,
            Err(ApiError("HTTP 500 Internal Server Error: boom".into()))
        );
        assert_eq!(
            api.bank_account("cmp_slow").await,
            Err(ApiError("timeout".into()))
        );

        let down = Http::new("http://127.0.0.1:1", Duration::from_secs(1)).unwrap();
        assert!(down.bank_account("cmp_123").await.is_err());
        assert!(Http::new("https://bank.example", Duration::from_secs(1)).is_err());
    }

    #[tokio::test]
    async fn http_post_payout_sends_the_body_of_the_spec() {
        let answer = server()
            .await
            .post_payout(&request("dsp_555-1"))
            .await
            .unwrap();
        assert_eq!(answer.estado, PayoutEstado::Ok);
        assert_eq!(answer.payout_id.as_deref(), Some("po_1"));
        let body = r#"{"idempotency_key":"dsp_555-1","company_id":"cmp_123","monto":8000.00,"moneda":"MXN","cuenta_bancaria":{"clabe":"012180001234567891","banco":"BBVA","titular":"Comercio Ejemplo SA de CV"}}"#;
        assert_eq!(answer.motivo.as_deref(), Some(body));
    }

    #[tokio::test]
    async fn http_get_payout() {
        let api = server().await;
        assert_eq!(
            api.get_payout("k_proceso").await,
            Ok(PayoutEstado::EnProceso)
        );
        assert_eq!(
            api.get_payout("k_unknown").await,
            Ok(PayoutEstado::NoEncontrado)
        );
        // An estado we do not know is not a result.
        assert!(api.get_payout("k_weird").await.is_err());
        assert!(api.get_payout("k_down").await.is_err());
        // A redirect to another payout is not followed.
        assert!(api.get_payout("k_moved").await.is_err());
    }

    #[test]
    fn pesos_have_two_decimals() {
        for (centavos, text) in [
            (800_000, "8000.00"),
            (5, "0.05"),
            (12_345, "123.45"),
            (-150, "-1.50"),
        ] {
            assert_eq!(pesos(centavos).get(), text);
        }
    }

    #[tokio::test]
    async fn fake_bank_accounts() {
        let api = FakeBankAccounts::default();
        assert_eq!(api.bank_account("cmp_1").await, Ok(None));
        api.add("cmp_1", cuenta());
        api.fail_next(1);
        assert!(api.bank_account("cmp_1").await.is_err());
        assert_eq!(api.bank_account("cmp_1").await, Ok(Some(cuenta())));
    }

    #[tokio::test]
    async fn fake_payments_pay_a_key_only_once() {
        let api = FakePayments::default();
        let first = api.post_payout(&request("k1")).await.unwrap();
        assert_eq!(api.post_payout(&request("k1")).await, Ok(first));
        assert_eq!(api.payouts().len(), 1);
        assert_eq!(api.get_payout("k1").await, Ok(PayoutEstado::Ok));
        assert_eq!(api.get_payout("k2").await, Ok(PayoutEstado::NoEncontrado));
    }

    #[tokio::test]
    async fn fake_payments_failures() {
        let api = FakePayments::default();
        api.on_next_posts([
            OnPost::Fail,
            OnPost::LoseAnswer(PayoutEstado::Ok),
            OnPost::Answer(PayoutEstado::Error),
            OnPost::LoseAnswer(PayoutEstado::EnProceso),
        ]);

        assert!(api.post_payout(&request("a")).await.is_err());
        assert_eq!(api.get_payout("a").await, Ok(PayoutEstado::NoEncontrado));

        assert!(api.post_payout(&request("b")).await.is_err());
        assert_eq!(api.get_payout("b").await, Ok(PayoutEstado::Ok));

        let answer = api.post_payout(&request("c")).await.unwrap();
        assert_eq!(
            (answer.estado, answer.motivo.is_some()),
            (PayoutEstado::Error, true)
        );
        assert_eq!(api.get_payout("c").await, Ok(PayoutEstado::Error));

        assert!(api.post_payout(&request("d")).await.is_err());
        assert_eq!(api.get_payout("d").await, Ok(PayoutEstado::EnProceso));
        api.settle("d", PayoutEstado::Ok);
        assert_eq!(api.get_payout("d").await, Ok(PayoutEstado::Ok));

        api.fail_next_gets(1);
        assert!(api.get_payout("b").await.is_err());
        assert_eq!(api.get_payout("b").await, Ok(PayoutEstado::Ok));

        // No steps left: the retry of "a" is paid.
        assert_eq!(
            api.post_payout(&request("a")).await.unwrap().estado,
            PayoutEstado::Ok
        );
        let keys: Vec<_> = api
            .payouts()
            .into_iter()
            .map(|p| p.request.idempotency_key)
            .collect();
        assert_eq!(keys, ["b", "c", "d", "a"]);
    }

    #[tokio::test]
    async fn fake_slow_answer() {
        let api = FakePayments::default();
        api.set_delay(Duration::from_millis(50));
        let start = Instant::now();
        assert_eq!(api.get_payout("k").await, Ok(PayoutEstado::NoEncontrado));
        assert!(start.elapsed() >= Duration::from_millis(50));
    }
}
