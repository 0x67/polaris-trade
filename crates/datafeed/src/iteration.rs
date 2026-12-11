//! Picks the iteration of the venue's document a session runs under: the
//! config's choice, then the tag in a capture header, then the capture's
//! date against the venue's table, then the newest the venue lists.

use crate::{
    ConfigError,
    venue::{Iteration, VenueDescriptor},
};

/// Where a session's iteration came from, most exact first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IterationSource {
    /// The config's `iteration` key.
    Config,
    /// Byte 14 of the capture header.
    CaptureTag,
    /// The capture header's date, looked up in the venue's table.
    CaptureDate,
    /// No other source gave one, so the newest the venue lists.
    Latest,
}

impl IterationSource {
    /// value of the `source` field in the start-up log line
    fn name(self) -> &'static str {
        match self {
            IterationSource::Config => "config",
            IterationSource::CaptureTag => "capture_tag",
            IterationSource::CaptureDate => "capture_date",
            IterationSource::Latest => "latest",
        }
    }
}

/// The iteration for a replay and the source that named it. `tag` and `date`
/// are 0 when the input has no MDC1 header.
///
/// # Errors
///
/// [`ConfigError::IterationUnknown`] or
/// [`ConfigError::CaptureIterationUnknown`] when the config or the capture
/// names an id the venue's table lacks. A capture from a newer build is
/// refused this way, not decoded under a guess.
pub(crate) fn resolve(
    venue: &VenueDescriptor,
    configured: u8,
    tag: u8,
    date: u32,
) -> Result<(u8, IterationSource), ConfigError> {
    let table = venue.iterations;
    let newest = newest(venue)?;
    let known = |id: u8| table.iter().any(|iteration| iteration.id == id);

    if configured != 0 {
        if !known(configured) {
            return Err(ConfigError::IterationUnknown {
                venue: venue.name,
                iteration: configured,
                known: table,
            });
        }
        return Ok((configured, IterationSource::Config));
    }

    if tag != 0 {
        if !known(tag) {
            return Err(ConfigError::CaptureIterationUnknown {
                venue: venue.name,
                iteration: tag,
                newest: *newest,
            });
        }
        return Ok((tag, IterationSource::CaptureTag));
    }

    Ok(match in_effect_on(table, date) {
        Some(id) => (id, IterationSource::CaptureDate),
        None => (newest.id, IterationSource::Latest),
    })
}

/// The iteration a live session runs under, which is always the newest: the
/// venue sends its current document, and a config key left over from a replay
/// must not pin production to an old one.
///
/// # Errors
///
/// [`ConfigError::LiveIterationSet`] when the config names an iteration.
pub(crate) fn live(venue: &VenueDescriptor, configured: u8) -> Result<u8, ConfigError> {
    if configured != 0 {
        return Err(ConfigError::LiveIterationSet {
            iteration: configured,
        });
    }
    newest(venue).map(|iteration| iteration.id)
}

/// The iteration for a replay, as [`resolve`], with one log line when the
/// result is a guess: `info` for a date lookup, `warn` when nothing named an
/// iteration and the venue has more than one, and `warn` when the tag used
/// disagrees with the date.
///
/// # Errors
///
/// As [`resolve`].
pub(crate) fn replay(
    venue: &VenueDescriptor,
    configured: u8,
    tag: u8,
    date: u32,
) -> Result<u8, ConfigError> {
    let (id, source) = resolve(venue, configured, tag, date)?;
    let doc_version = venue
        .iterations
        .iter()
        .find(|iteration| iteration.id == id)
        .map_or("", |iteration| iteration.doc_version);
    let (venue_name, source_name) = (venue.name, source.name());

    match source {
        IterationSource::CaptureDate => tracing::info!(
            venue = venue_name,
            iteration = id,
            doc_version,
            source = source_name,
            "iteration resolved from the capture date"
        ),
        // a venue with one iteration has nothing to guess between
        IterationSource::Latest if venue.iterations.len() > 1 => tracing::warn!(
            venue = venue_name,
            iteration = id,
            doc_version,
            source = source_name,
            "neither the config nor the input names an iteration; using the newest"
        ),
        IterationSource::CaptureTag => {
            if let Some(by_date) = in_effect_on(venue.iterations, date)
                && by_date != id
            {
                tracing::warn!(
                    venue = venue_name,
                    iteration = id,
                    doc_version,
                    source = source_name,
                    by_date,
                    "capture tag and capture date name different iterations; using the tag"
                );
            }
        }
        IterationSource::Config | IterationSource::Latest => {}
    }
    Ok(id)
}

/// the last entry of the venue's table. A registry refuses an empty table,
/// but a host can hand a session a descriptor it never registered.
fn newest(venue: &VenueDescriptor) -> Result<&'static Iteration, ConfigError> {
    venue
        .iterations
        .last()
        .ok_or(ConfigError::VenueWithoutIterations { name: venue.name })
}

/// id of the iteration in effect on `date` (`YYYYMMDD`): the newest entry
/// whose effective date is on or before it, or the oldest entry for a date
/// before every effective date. `None` when `date` is 0 or no entry has an
/// effective date. An entry without one is never picked by date.
fn in_effect_on(table: &[Iteration], date: u32) -> Option<u8> {
    if date == 0 || table.iter().all(|iteration| iteration.effective == 0) {
        return None;
    }
    table
        .iter()
        .rev()
        .find(|iteration| iteration.effective != 0 && iteration.effective <= date)
        .or(table.first())
        .map(|iteration| iteration.id)
}

#[cfg(test)]
mod tests;
