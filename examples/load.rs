//! Fake transaction producer: a load test of the service (DESIGN.md sections 6 and 7).
//!
//! 1,000 companies. HOT of them (default 50, so 5%) send 95% of RATE, the others send 5%. As the contract
//! says, a company sends one request at a time: the list of all its transactions made since its last
//! request, at most one request every TICK_MS. A failed request (timeout, connection error, 5xx) is sent
//! again with the same ids.
//!
//! After each 200, it reads `GET /companies/{id}/balance` until `ultima_transaccion_id` is the last id of
//! the list, and checks `saldo_total`. Only this producer writes its companies, so both must match.
//! Delays are counted per transaction, from the moment its request is sent.
//!
//! Run the service first (`cargo run --release`), then:
//!     cargo run --release --example load
//! Settings (env): URL=http://localhost:8080 RATE=5000 SECS=60 HOT=50 TICK_MS=100

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{Days, NaiveDate, Utc};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep, sleep_until};

const COMPANIES: usize = 1000;
const MAX_LIST: u64 = 1000;
/// The delays are also shown per window of this many seconds, to see a pause of the database.
const WINDOW_SECS: u64 = 10;

#[derive(Default)]
struct Stats {
    /// Request sent -> 200 (the commit is done). One value per transaction.
    post: Vec<Duration>,
    /// Request sent -> a balance read shows the transaction. One value per transaction, by window.
    visible: BTreeMap<u64, Vec<Duration>>,
    requests: u64,
    retries: u64,
    /// Balance reads. Equal to the requests if the first read after each 200 shows the transaction.
    reads: u64,
    rechazadas: u64,
    wrong_saldo: u64,
}

struct Company {
    id: String,
    /// Transactions per second.
    rate: f64,
    /// 0..1, spreads the requests of the companies in time.
    phase: f64,
}

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[tokio::main]
async fn main() {
    let url: String = env("URL", "http://localhost:8080".into());
    let rate: f64 = env("RATE", 5000.0);
    let secs: f64 = env("SECS", 60.0);
    let hot: usize = env("HOT", 50).clamp(1, COMPANIES - 1);
    let tick = Duration::from_millis(env("TICK_MS", 100));
    println!(
        "{COMPANIES} companies, {hot} of them send 95%; {rate}/s for {secs} s; a list every {tick:?} at most"
    );

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let run = Utc::now().timestamp(); // new companies and ids in each run
    let today = balances::domain::today(Utc::now());
    let start = Instant::now() + Duration::from_millis(100);
    let end = start + Duration::from_secs_f64(secs);
    let tasks: Vec<_> = (0..COMPANIES)
        .map(|k| {
            let (share, count, i) = if k < hot {
                (0.95, hot, k)
            } else {
                (0.05, COMPANIES - hot, k - hot)
            };
            let company = Company {
                id: format!("ld{run}_c{k:04}"),
                rate: rate * share / count as f64,
                phase: i as f64 / count as f64,
            };
            tokio::spawn(send(
                http.clone(),
                url.clone(),
                company,
                today,
                tick,
                start,
                end,
            ))
        })
        .collect();

    let mut all = Stats::default();
    for task in tasks {
        let s = task.await.unwrap();
        all.post.extend(s.post);
        for (window, v) in s.visible {
            all.visible.entry(window).or_default().extend(v);
        }
        all.requests += s.requests;
        all.retries += s.retries;
        all.reads += s.reads;
        all.rechazadas += s.rechazadas;
        all.wrong_saldo += s.wrong_saldo;
    }

    let n = all.post.len();
    println!(
        "sent {n} transactions ({:.0}/s) in {} requests ({:.1} per request); {} retries; {} rechazadas",
        n as f64 / secs,
        all.requests,
        n as f64 / all.requests as f64,
        all.retries,
        all.rechazadas,
    );
    println!(
        "{} balance reads; wrong saldo_total: {}",
        all.reads, all.wrong_saldo
    );
    println!(
        "POST answer (commit):          {}",
        percentiles(&mut all.post)
    );
    let mut visible: Vec<Duration> = all.visible.values().flatten().copied().collect();
    println!(
        "balance shows the transaction: {}",
        percentiles(&mut visible)
    );
    for (window, v) in &mut all.visible {
        let from = window * WINDOW_SECS;
        println!(
            "  {from:>3}-{:<3} s: {:>6} transactions, {}",
            from + WINDOW_SECS,
            v.len(),
            percentiles(v)
        );
    }
}

/// The producer of one company.
async fn send(
    http: reqwest::Client,
    url: String,
    c: Company,
    today: NaiveDate,
    tick: Duration,
    start: Instant,
    end: Instant,
) -> Stats {
    let mut s = Stats::default();
    let mut saldo = 0i64; // expected saldo_total, centavos
    let mut sent = 0u64;
    let mut next_request = start + tick.mul_f64(c.phase);
    loop {
        // Transaction k is made at start + (k + 1 - phase) / rate.
        let next_txn = start + Duration::from_secs_f64((sent as f64 + 1.0 - c.phase) / c.rate);
        sleep_until(next_txn.max(next_request)).await;
        let sent_at = Instant::now();
        if sent_at >= end {
            return s;
        }
        let made = ((sent_at - start).as_secs_f64() * c.rate + c.phase) as u64;
        let list: Vec<u64> = (sent..made.min(sent + MAX_LIST)).collect();
        let Some(&last) = list.last() else { continue };
        sent = last + 1;
        next_request = sent_at + tick;

        let items: Vec<Value> = list.iter().map(|&k| item(&c.id, k, today)).collect();
        let results = post(&http, &url, &items, &mut s).await;
        let post_time = sent_at.elapsed();
        for (&k, r) in list.iter().zip(&results) {
            if r["estado"] == "aplicada" {
                saldo += kind(k).2;
            } else {
                s.rechazadas += 1;
            }
        }

        let last_id = txn_id(&c.id, last);
        let balance = shown(&http, &url, &c.id, &last_id, &mut s).await;
        let visible = sent_at.elapsed();
        if (balance["saldo_total"].as_f64().unwrap() * 100.0).round() as i64 != saldo {
            s.wrong_saldo += 1;
        }
        s.post.extend(std::iter::repeat_n(post_time, list.len()));
        let window = (sent_at - start).as_secs() / WINDOW_SECS;
        s.visible
            .entry(window)
            .or_default()
            .extend(std::iter::repeat_n(visible, list.len()));
    }
}

/// `POST /transactions`; sends the same list again after a timeout, a connection error or a 5xx.
async fn post(http: &reqwest::Client, url: &str, items: &[Value], s: &mut Stats) -> Vec<Value> {
    let mut wait = Duration::from_millis(50);
    loop {
        s.requests += 1;
        match http
            .post(format!("{url}/transactions"))
            .json(items)
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => {
                if let Ok(results) = r.json().await {
                    return results;
                }
            }
            Ok(r) if !r.status().is_server_error() => {
                panic!("{}: {}", r.status(), r.text().await.unwrap_or_default())
            }
            _ => {}
        }
        s.retries += 1;
        sleep(wait).await;
        wait = (wait * 2).min(Duration::from_secs(1));
    }
}

/// Reads the balance until it shows `last_id`.
async fn shown(
    http: &reqwest::Client,
    url: &str,
    company: &str,
    last_id: &str,
    s: &mut Stats,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        s.reads += 1;
        let read = http
            .get(format!("{url}/companies/{company}/balance"))
            .send()
            .await;
        if let Ok(r) = read
            && let Ok(balance) = r.json::<Value>().await
            && balance["ultima_transaccion_id"] == last_id
        {
            return balance;
        }
        assert!(
            Instant::now() < deadline,
            "the balance does not show {last_id} 5 s after the 200"
        );
        sleep(Duration::from_millis(1)).await;
    }
}

fn txn_id(company: &str, k: u64) -> String {
    format!("{company}-{k}")
}

/// Mix: 1 devolucion and 1 contracargo in every 20 transactions, the rest cargo. (tipo, monto, centavos)
fn kind(k: u64) -> (&'static str, &'static str, i64) {
    match k % 20 {
        0 => ("devolucion", "50.00", -5000),
        1 => ("contracargo", "10.00", -1000),
        _ => ("cargo", "100.00", 10000),
    }
}

fn item(company: &str, k: u64, today: NaiveDate) -> Value {
    let (tipo, monto, _) = kind(k);
    json!({
        "transaction_id": txn_id(company, k),
        "company_id": company,
        "tipo": tipo,
        "monto": monto,
        "fecha_creacion": Utc::now().to_rfc3339(),
        "fecha_disponibilidad": (today + Days::new(k % 3)).to_string(),
    })
}

/// Nearest-rank percentiles, in ms.
fn percentiles(v: &mut [Duration]) -> String {
    if v.is_empty() {
        return "no data".into();
    }
    v.sort();
    let ms = |p: f64| {
        let i = ((p * v.len() as f64).ceil() as usize).clamp(1, v.len()) - 1;
        v[i].as_secs_f64() * 1000.0
    };
    format!(
        "p50 {:.1} ms, p95 {:.1} ms, p99 {:.1} ms, max {:.1} ms",
        ms(0.50),
        ms(0.95),
        ms(0.99),
        ms(1.0)
    )
}
