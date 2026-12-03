//! Trade-date session windows under a venue's [`SessionModel`]:
//! [`resolve_session`] places a receive instant in its session and returns the
//! `[start, end)` anchors, and the civil-date helpers step a `YYYYMMDD` label
//! by whole days.

use jiff::{Span, civil::Date};
use md_pipeline::{BundledTzdb, SessionModel};

/// Civil date of a `YYYYMMDD` label, or `None` when it names no real day.
pub(crate) fn civil_date(yyyymmdd: u32) -> Option<Date> {
    let year = i16::try_from(yyyymmdd / 10_000).ok()?;
    let month = i8::try_from((yyyymmdd / 100) % 100).ok()?;
    let day = i8::try_from(yyyymmdd % 100).ok()?;
    Date::new(year, month, day).ok()
}

/// Whole days from `from` to `to`, both `YYYYMMDD` labels. `None` when
/// either label names no real day.
pub(crate) fn day_delta(from: u32, to: u32) -> Option<i64> {
    let span = civil_date(from)?.until(civil_date(to)?).ok()?;
    Some(i64::from(span.get_days()))
}

/// `YYYYMMDD` trade date `delta` days after `yyyymmdd`. Advances the date-dir
/// name across a session roll by the observed session-label advance. `None`
/// when the label or the result is not a real day in years 0 to 9999.
pub(crate) fn add_days(yyyymmdd: u32, delta: i64) -> Option<u32> {
    let date = civil_date(yyyymmdd)?
        .checked_add(Span::new().try_days(delta).ok()?)
        .ok()?;
    let year = u32::try_from(date.year()).ok()?;
    Some(
        year * 10_000
            + u32::from(date.month().unsigned_abs()) * 100
            + u32::from(date.day().unsigned_abs()),
    )
}

/// One trade-date session: its `yyyymmdd` label and `[start, end)`
/// anchors, epoch ns. `end` is the next date's anchor, so a DST session spans
/// 23h or 25h.
pub(crate) struct OpenSession {
    pub(crate) label: u32,
    pub(crate) start: u64,
    pub(crate) end: u64,
}

/// Label and `[start, end)` anchors of the session holding `ts_recv`, or
/// `None` when the venue's session model cannot place it (an unknown
/// zone). A session that opens before the epoch starts at `0`, so a
/// synthetic replay stamped from `0` still lands in its first session.
pub(crate) fn resolve_session(
    model: &SessionModel,
    tzdb: &BundledTzdb,
    ts_recv: u64,
) -> Option<OpenSession> {
    let label = model.session_label(ts_recv, tzdb)?;
    let start = match model.resolve_anchor(label, tzdb) {
        Some(start) => start,
        // Only the session holding the epoch can open before it. Any other
        // unresolved anchor is a zone failure and must not clamp.
        None if model.session_label(0, tzdb) == Some(label) => 0,
        None => return None,
    };
    Some(OpenSession {
        label,
        start,
        end: model.resolve_anchor(add_days(label, 1)?, tzdb)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // 1970-01-01 to 2024-03-10 by hand: 54 years of 365 days plus 13 leap
    // days (1972 to 2020) reach 2024-01-01 at 19723; January (31) and a
    // leap February (29) reach 2024-03-01 at 19783; 9 more days give 19792.
    const EPOCH_TO_2024_03_10: i64 = 19_792;

    #[test]
    fn day_arithmetic_matches_a_hand_counted_epoch_offset() {
        assert_eq!(day_delta(19700101, 20240310), Some(EPOCH_TO_2024_03_10));
        assert_eq!(add_days(19700101, EPOCH_TO_2024_03_10), Some(20240310));
    }

    #[test]
    fn dates_that_do_not_exist_have_no_day_arithmetic() {
        for label in [20230230, 20231301, 0, 20230010] {
            assert_eq!(add_days(label, 1), None, "{label}");
            assert_eq!(day_delta(label, 20240310), None, "{label}");
        }
        assert_eq!(add_days(99991231, 1), None);
    }
}
