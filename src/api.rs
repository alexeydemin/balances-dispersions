//! HTTP API.

use axum::{
    Router,
    extract::State,
    http::StatusCode,
    routing::{get, post},
};
use sqlx::PgPool;

use crate::{intake, reads, report};

/// `reports` is a separate small pool for CSV downloads: a download holds its connection until it
/// ends, so slow downloads must not take the connections of transactions, reads and payouts.
pub fn router(pool: PgPool, reports: PgPool) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/transactions", post(intake::post_transactions))
        .route("/companies/{company_id}/balance", get(reads::balance))
        .route(
            "/companies/{company_id}/dispersions",
            get(reads::dispersions),
        )
        .with_state(pool)
        .merge(
            Router::new()
                .route(
                    "/dispersions/{dispersion_id}/report.csv",
                    get(report::report),
                )
                .with_state(reports),
        )
}

/// 200 when the database answers, else 503.
async fn health(State(pool): State<PgPool>) -> StatusCode {
    match sqlx::query("SELECT 1").execute(&pool).await {
        Ok(_) => StatusCode::OK,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;
    use std::time::Duration;

    #[tokio::test]
    async fn health_is_503_when_database_does_not_answer() {
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(1))
            .connect_lazy("postgres://x@127.0.0.1:1/x")
            .unwrap();
        assert_eq!(health(State(pool)).await, StatusCode::SERVICE_UNAVAILABLE);
    }
}
