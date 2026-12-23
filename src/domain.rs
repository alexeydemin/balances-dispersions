//! Business rules without database or network: money, transaction rules, payout day.
//!
//! Money is always integer centavos (`i64`), never floating point.

use chrono::{DateTime, Days, NaiveDate, Timelike, Utc};
use chrono_tz::Tz;

/// All dates of the system are Mexico City dates. Mexico City has no summer time since 2022.
pub const TZ: Tz = chrono_tz::America::Mexico_City;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tipo {
    Cargo,
    Devolucion,
    Contracargo,
}

impl Tipo {
    /// The amount with its effect on the balance: a cargo adds, a devolucion or a contracargo takes away.
    pub fn signed(self, monto: i64) -> i64 {
        match self {
            Tipo::Cargo => monto,
            Tipo::Devolucion | Tipo::Contracargo => -monto,
        }
    }
}

/// Parses pesos with 0, 1 or 2 decimals into centavos: `"150"` -> `15000`, `"150.5"` -> `15050`,
/// `"150.25"` -> `15025`. `None` for anything else: a sign, spaces, more decimals, a dot without digits on
/// both sides, zero, or more than `i64` holds.
pub fn parse_monto(s: &str) -> Option<i64> {
    let (pesos, decimals) = s.split_once('.').unwrap_or((s, "00"));
    let digits = |p: &str| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit());
    if !digits(pesos) || !digits(decimals) || decimals.len() > 2 {
        return None;
    }
    // ".5" is 50 centavos, ".05" is 5.
    let centavos = decimals.parse::<i64>().ok()? * if decimals.len() == 1 { 10 } else { 1 };
    let monto = pesos
        .parse::<i64>()
        .ok()?
        .checked_mul(100)?
        .checked_add(centavos)?;
    (monto > 0).then_some(monto)
}

/// Formats centavos as pesos with 2 decimals: `15025` -> `"150.25"`, `-5` -> `"-0.05"`.
pub fn pesos(centavos: i64) -> String {
    let sign = if centavos < 0 { "-" } else { "" };
    let abs = centavos.unsigned_abs();
    format!("{sign}{}.{:02}", abs / 100, abs % 100)
}

/// Decides one transaction against the locked balance (DESIGN.md section 5.1).
/// Returns the signed change of `saldo_total`, or `None` when a devolucion is rejected (saldo_insuficiente).
/// Cargo and contracargo are always applied; a devolucion only if `saldo_total >= monto`.
pub fn decide(tipo: Tipo, monto: i64, saldo_total: i64) -> Option<i64> {
    (tipo != Tipo::Devolucion || saldo_total >= monto).then(|| tipo.signed(monto))
}

/// The Mexico City date at `now`.
pub fn today(now: DateTime<Utc>) -> NaiveDate {
    now.with_timezone(&TZ).date_naive()
}

/// P, the next payout day: today before 01:00 Mexico City time, else tomorrow.
///
/// A transaction goes to the dispersion of `fecha_disponibilidad.max(P)`; a dispersion with `fecha < P` is due.
/// Compute P once per request, after the balance locks are taken, so a request that waited for a lock
/// past 01:00 uses the new P.
pub fn payout_day(now: DateTime<Utc>) -> NaiveDate {
    let local = now.with_timezone(&TZ);
    let today = local.date_naive();
    if local.hour() < 1 {
        today
    } else {
        today + Days::new(1)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Saldos {
    pub saldo_disponible: i64,
    pub saldo_pendiente: i64,
}

/// `saldo_pendiente` is the money with a `fecha_disponibilidad` after `today`; `saldo_disponible` is
/// `saldo_total` minus it. `availability` holds the signed sum per `fecha_disponibilidad`.
pub fn saldos(saldo_total: i64, availability: &[(NaiveDate, i64)], today: NaiveDate) -> Saldos {
    // In i128 the order of the rows never matters; only a result that itself does not fit in i64 panics.
    let pendiente: i128 = availability
        .iter()
        .filter(|(fecha, _)| *fecha > today)
        .map(|&(_, monto)| i128::from(monto))
        .sum();
    let disponible = i128::from(saldo_total) - pendiente;
    Saldos {
        saldo_disponible: i64::try_from(disponible).expect("saldo_disponible out of i64"),
        saldo_pendiente: i64::try_from(pendiente).expect("saldo_pendiente out of i64"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    fn date(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }

    #[test]
    fn parse_monto_takes_pesos_with_up_to_two_decimals() {
        assert_eq!(parse_monto("150.25"), Some(15025));
        assert_eq!(parse_monto("150.5"), Some(15050));
        assert_eq!(parse_monto("150"), Some(15000));
        assert_eq!(parse_monto("8000.00"), Some(800_000));
        assert_eq!(parse_monto("0.01"), Some(1));
        assert_eq!(parse_monto("0.05"), Some(5));
        assert_eq!(parse_monto("0.5"), Some(50));
        assert_eq!(parse_monto("1"), Some(100));
        assert_eq!(parse_monto("92233720368547758"), Some(i64::MAX - 7));
        assert_eq!(parse_monto("92233720368547758.0"), Some(i64::MAX - 7));
        assert_eq!(parse_monto("92233720368547758.07"), Some(i64::MAX));
    }

    #[test]
    fn parse_monto_rejects_bad_amounts() {
        for s in [
            "1.234",
            "-5",
            "abc",
            "",
            "0",
            "0.0",
            "0.00",
            "150.",
            "1.",
            ".50",
            "+5.00",
            "-0.01",
            " 5.00",
            "5.00 ",
            "1e3",
            "1,50",
            "1.2.3",
            ".",
            "92233720368547758.08",
            "92233720368547758.1",
            "92233720368547759",
            "١٢.٠٠",
            "١٢",
        ] {
            assert_eq!(parse_monto(s), None, "{s:?}");
        }
    }

    #[test]
    fn pesos_has_two_decimals_and_a_sign() {
        assert_eq!(pesos(15025), "150.25");
        assert_eq!(pesos(800_000), "8000.00");
        assert_eq!(pesos(5), "0.05");
        assert_eq!(pesos(0), "0.00");
        assert_eq!(pesos(-5), "-0.05");
        assert_eq!(pesos(-15025), "-150.25");
        assert_eq!(pesos(i64::MIN), "-92233720368547758.08");
        for centavos in [1, 99, 100, 15025, i64::MAX] {
            assert_eq!(parse_monto(&pesos(centavos)), Some(centavos));
        }
    }

    #[test]
    fn signed_follows_tipo() {
        assert_eq!(Tipo::Cargo.signed(100), 100);
        assert_eq!(Tipo::Devolucion.signed(100), -100);
        assert_eq!(Tipo::Contracargo.signed(100), -100);
    }

    #[test]
    fn cargo_and_contracargo_are_always_applied() {
        assert_eq!(decide(Tipo::Cargo, 100, 0), Some(100));
        assert_eq!(decide(Tipo::Cargo, 100, -500), Some(100));
        assert_eq!(decide(Tipo::Contracargo, 100, 0), Some(-100));
        assert_eq!(decide(Tipo::Contracargo, 100, -500), Some(-100));
    }

    #[test]
    fn devolucion_is_applied_only_if_the_balance_stays_at_zero_or_more() {
        assert_eq!(decide(Tipo::Devolucion, 100, 250), Some(-100));
        assert_eq!(decide(Tipo::Devolucion, 100, 100), Some(-100)); // exactly 0 after it
        assert_eq!(decide(Tipo::Devolucion, 100, 99), None); // would be -0.01
        assert_eq!(decide(Tipo::Devolucion, 100, 0), None);
        assert_eq!(decide(Tipo::Devolucion, 100, -500), None);
    }

    #[test]
    fn payout_day_is_today_before_01_00_mexico_city_else_tomorrow() {
        // Mexico City is UTC-6 all year.
        assert_eq!(payout_day(utc("2026-12-23T06:00:00Z")), date("2026-12-23")); // 00:00:00
        assert_eq!(payout_day(utc("2026-12-23T06:59:59Z")), date("2026-12-23")); // 00:59:59
        assert_eq!(
            payout_day(utc("2026-12-23T06:59:59.999Z")),
            date("2026-12-23")
        );
        assert_eq!(payout_day(utc("2026-12-23T07:00:00Z")), date("2026-12-24")); // 01:00:00
        assert_eq!(payout_day(utc("2026-12-24T05:59:59Z")), date("2026-12-24")); // 23:59:59 on the 23rd
        assert_eq!(payout_day(utc("2026-07-01T06:59:59Z")), date("2026-07-01")); // no summer time
        assert_eq!(payout_day(utc("2026-07-01T07:00:00Z")), date("2026-07-02"));
        assert_eq!(payout_day(utc("2026-12-31T07:00:00Z")), date("2027-01-01")); // end of year
    }

    #[test]
    fn today_is_the_mexico_city_date() {
        assert_eq!(today(utc("2026-12-23T05:59:59Z")), date("2026-12-22"));
        assert_eq!(today(utc("2026-12-23T06:00:00Z")), date("2026-12-23"));
    }

    #[test]
    fn only_future_availability_is_pending() {
        let rows = [
            (date("2026-12-22"), 1000),
            (date("2026-12-23"), 200), // available today
            (date("2026-12-24"), 30),
            (date("2026-12-30"), -5), // a devolucion with a future date
        ];
        let expected = Saldos {
            saldo_disponible: 1200,
            saldo_pendiente: 25,
        };
        assert_eq!(saldos(1225, &rows, date("2026-12-23")), expected);

        let expected = Saldos {
            saldo_disponible: 700,
            saldo_pendiente: 0,
        };
        assert_eq!(saldos(700, &[], date("2026-12-23")), expected);
    }

    #[test]
    fn saldos_do_not_depend_on_the_order_of_rows() {
        let big = 1_i64 << 62;
        let rows = [
            (date("2027-01-01"), big),
            (date("2027-01-02"), big),
            (date("2027-01-03"), -big),
            (date("2027-01-04"), -big),
        ];
        let expected = Saldos {
            saldo_disponible: 0,
            saldo_pendiente: 0,
        };
        assert_eq!(saldos(0, &rows, date("2026-12-23")), expected);

        let rows = [
            (date("2027-01-01"), i64::MAX),
            (date("2027-01-02"), 1),
            (date("2027-01-03"), -1),
        ];
        let expected = Saldos {
            saldo_disponible: 0,
            saldo_pendiente: i64::MAX,
        };
        assert_eq!(saldos(i64::MAX, &rows, date("2026-12-23")), expected);
    }

    #[test]
    #[should_panic(expected = "saldo_pendiente out of i64")]
    fn saldos_panic_when_saldo_pendiente_does_not_fit_in_i64() {
        let big = 1_i64 << 62;
        let rows = [(date("2027-01-01"), big), (date("2027-01-02"), big)];
        saldos(0, &rows, date("2026-12-23"));
    }

    #[test]
    #[should_panic(expected = "saldo_disponible out of i64")]
    fn saldos_panic_when_saldo_disponible_does_not_fit_in_i64() {
        saldos(i64::MAX, &[(date("2027-01-01"), -1)], date("2026-12-23"));
    }
}
