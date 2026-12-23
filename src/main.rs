use balances::{clients::Http, payouts};
use std::error::Error;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let pool = sqlx::PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    sqlx::migrate!().run(&pool).await?;

    // The payout loop runs only when both APIs are set.
    let url = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    match (url("BANK_ACCOUNTS_URL"), url("PAYMENTS_URL")) {
        (Some(bank), Some(pay)) => {
            let timeout = std::time::Duration::from_secs(5);
            let (bank, pay) = (Http::new(&bank, timeout)?, Http::new(&pay, timeout)?);
            let pool = pool.clone();
            tokio::spawn(async move { payouts::run(&pool, &bank, &pay).await });
        }
        (None, None) => println!("payout loop off: BANK_ACCOUNTS_URL and PAYMENTS_URL are not set"),
        (bank, _) => {
            let missing = if bank.is_none() {
                "BANK_ACCOUNTS_URL"
            } else {
                "PAYMENTS_URL"
            };
            return Err(format!("{missing} is not set: set both API URLs, or none").into());
        }
    }

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await?;
    println!("listening on {}", listener.local_addr()?);
    axum::serve(listener, balances::api::router(pool)).await?;
    Ok(())
}
