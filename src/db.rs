//! SQL queries.

#[cfg(test)]
mod tests {
    use sqlx::PgPool;

    macro_rules! txn {
        ($values:literal) => {
            concat!(
                "INSERT INTO transactions (transaction_id, company_id, tipo, monto, estado, ",
                "fecha_creacion, fecha_disponibilidad, fecha_dispersion) VALUES ",
                $values
            )
        };
    }
    macro_rules! dsp {
        ($values:literal) => {
            concat!(
                "INSERT INTO dispersions (company_id, fecha, monto, transacciones, estado, ",
                "intentos, absorbida_por, cuenta_bancaria, enviada_en) VALUES ",
                $values
            )
        };
    }

    /// Valid rows of every kind the design allows.
    const GOOD: &str = concat!(
        "INSERT INTO balances (company_id) VALUES ('cmp_1');",
        "INSERT INTO dispersions (dispersion_id, company_id, fecha, monto, transacciones, estado,",
        " intentos, cuenta_bancaria, enviada_en)",
        " VALUES ('dsp_sent', 'cmp_1', '2026-12-02', 300, 2, 'enviada', 1, '{}', now());",
        dsp!("('cmp_1', '2026-12-01', 100, 1, 'absorbida', 0, 'dsp_sent', NULL, NULL);"),
        dsp!("('cmp_1', '2026-12-03', -50, 1, 'proyectada', 0, NULL, NULL, NULL);"),
        txn!("('txn_1', 'cmp_1', 'cargo', 100, 'aplicada', now(), '2026-12-01', '2026-12-01'),"),
        "('txn_2', 'cmp_1', 'devolucion', 500, 'rechazada', now(), '2026-12-01', NULL),",
        "('txn_3', 'cmp_1', 'contracargo', 50, 'aplicada', now(), '2026-12-01', '2026-12-03');",
        "INSERT INTO availability_totals VALUES ('cmp_1', '2026-12-01', 50);",
    );

    /// Each statement breaks one rule. The database must refuse it with that constraint.
    #[rustfmt::skip]
    const BAD: &[(&str, &str)] = &[
        ("transactions_pkey",                             txn!("('txn_1', 'cmp_1', 'cargo', 1, 'aplicada', now(), '2026-12-01', '2026-12-01')")),
        ("transactions_monto_check",                      txn!("('txn_9', 'cmp_1', 'cargo', 0, 'aplicada', now(), '2026-12-01', '2026-12-01')")),
        ("transactions_tipo_check",                       txn!("('txn_9', 'cmp_1', 'abono', 1, 'aplicada', now(), '2026-12-01', '2026-12-01')")),
        ("transactions_estado_check",                     txn!("('txn_9', 'cmp_1', 'devolucion', 1, 'pendiente', now(), '2026-12-01', NULL)")),
        ("transactions_only_devolucion_rechazada",        txn!("('txn_9', 'cmp_1', 'contracargo', 1, 'rechazada', now(), '2026-12-01', NULL)")),
        ("transactions_aplicada_has_dispersion",          txn!("('txn_9', 'cmp_1', 'cargo', 1, 'aplicada', now(), '2026-12-01', NULL)")),
        ("transactions_aplicada_has_dispersion",          txn!("('txn_9', 'cmp_1', 'devolucion', 1, 'rechazada', now(), '2026-12-01', '2026-12-01')")),
        ("transactions_dispersion_after_disponibilidad",  txn!("('txn_9', 'cmp_1', 'cargo', 1, 'aplicada', now(), '2026-12-02', '2026-12-01')")),
        ("availability_totals_company_id_fkey",           "INSERT INTO availability_totals VALUES ('cmp_x', '2026-12-01', 1)"),
        ("dispersions_company_id_fkey",                   dsp!("('cmp_x', '2026-12-09', 1, 1, 'proyectada', 0, NULL, NULL, NULL)")),
        ("dispersions_company_id_fecha_key",              dsp!("('cmp_1', '2026-12-03', 1, 1, 'proyectada', 0, NULL, NULL, NULL)")),
        ("dispersions_transacciones_check",               dsp!("('cmp_1', '2026-12-09', 1, 0, 'proyectada', 0, NULL, NULL, NULL)")),
        ("dispersions_estado_check",                      dsp!("('cmp_1', '2026-12-09', 1, 1, 'cancelada', 1, NULL, '{}', now())")),
        ("dispersions_absorbida_por",                     dsp!("('cmp_1', '2026-12-09', 1, 1, 'absorbida', 0, NULL, NULL, NULL)")),
        ("dispersions_absorbida_por",                     dsp!("('cmp_1', '2026-12-09', 1, 1, 'proyectada', 0, 'dsp_sent', NULL, NULL)")),
        ("dispersions_absorbida_por_fkey",                dsp!("('cmp_1', '2026-12-09', 1, 1, 'absorbida', 0, 'dsp_x', NULL, NULL)")),
        ("dispersions_sent_has_intentos",                 dsp!("('cmp_1', '2026-12-09', 1, 1, 'enviada', 0, NULL, '{}', now())")),
        ("dispersions_sent_has_intentos",                 dsp!("('cmp_1', '2026-12-09', 1, 1, 'proyectada', 1, NULL, '{}', now())")),
        ("dispersions_sent_has_account",                  dsp!("('cmp_1', '2026-12-09', 1, 1, 'fallida', 1, NULL, NULL, now())")),
        ("dispersions_sent_has_account",                  dsp!("('cmp_1', '2026-12-09', 1, 1, 'pagada', 1, NULL, '{}', NULL)")),
    ];

    #[sqlx::test]
    #[ignore = "needs PostgreSQL: docker compose up -d db, DATABASE_URL, cargo test -- --ignored"]
    async fn schema_refuses_bad_rows(pool: PgPool) {
        sqlx::raw_sql(GOOD).execute(&pool).await.unwrap();
        for (constraint, sql) in BAD {
            let err = sqlx::query(*sql).execute(&pool).await.expect_err(sql);
            let got = err.as_database_error().and_then(|e| e.constraint());
            assert_eq!(got, Some(*constraint), "{sql}: {err}");
        }
    }
}
