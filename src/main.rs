use balances::{clients::Http, payouts};
use std::error::Error;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let db = std::env::var("DATABASE_URL")?;
    let pool = sqlx::PgPool::connect(&db).await?;
    sqlx::migrate!().run(&pool).await?;
    let reports = sqlx::postgres::PgPoolOptions::new()
        .max_connections(3)
        .connect(&db)
        .await?;

    let url = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    match (url("BANK_ACCOUNTS_URL"), url("PAYMENTS_URL")) {
        (Some(bank), Some(pay)) => {
            let timeout = std::time::Duration::from_secs(5);
            let (bank, pay) = (Http::new(&bank, timeout)?, Http::new(&pay, timeout)?);
            let pool = pool.clone();
            tokio::spawn(async move { payouts::run(&pool, &bank, &pay).await });
        }
        _ => println!("payout loop off: set BANK_ACCOUNTS_URL and PAYMENTS_URL"),
    }

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await?;
    println!("listening on {}", listener.local_addr()?);
    axum::serve(listener, balances::api::router(pool, reports)).await?;
    Ok(())
}
