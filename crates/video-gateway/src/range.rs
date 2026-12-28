use std::ops::Range;

use axum::http::{
    HeaderMap, Method,
    header::{IF_RANGE, RANGE},
};

use crate::error::ApiError;

/// The bytes that a request asks for, or `None` for the whole file. HTTP lets a server
/// ignore a range, which this does with several at once and with any it cannot read.
pub(crate) fn requested(
    method: &Method,
    headers: &HeaderMap,
    size: u64,
) -> Result<Option<Range<u64>>, ApiError> {
    // If-Range names a version of the file. This server never sends one, so none can match.
    if method != Method::GET || headers.contains_key(IF_RANGE) {
        return Ok(None);
    }
    let header = headers.get(RANGE).and_then(|range| range.to_str().ok());
    let Some(range) = header.and_then(|range| parse(range, size)) else {
        return Ok(None);
    };
    if range.is_empty() {
        return Err(ApiError::OutsideVideo { size });
    }
    Ok(Some(range))
}

/// The result is empty if no byte of the file is in the range.
fn parse(header: &str, size: u64) -> Option<Range<u64>> {
    let (unit, range) = header.split_once('=')?;
    if !unit.trim().eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (first, last) = range.split_once('-')?;
    match (first.trim(), last.trim()) {
        ("", count) => Some(size.saturating_sub(number(count)?)..size),
        (first, "") => Some(number(first)?..size),
        (first, last) => {
            let (first, last) = (number(first)?, number(last)?);
            (first <= last).then(|| first..last.saturating_add(1).min(size))
        }
    }
}

fn number(text: &str) -> Option<u64> {
    let digits = text.bytes().all(|byte| byte.is_ascii_digit());
    digits.then(|| text.parse().ok())?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ask(range: &str) -> Result<Option<Range<u64>>, u64> {
        let headers = HeaderMap::from_iter([(RANGE, range.parse().unwrap())]);
        requested(&Method::GET, &headers, 100).map_err(|error| match error {
            ApiError::OutsideVideo { size } => size,
            other => panic!("{other}"),
        })
    }

    #[test]
    fn one_range_is_understood() {
        assert_eq!(ask("bytes=0-0"), Ok(Some(0..1)));
        assert_eq!(ask("bytes=10-19"), Ok(Some(10..20)));
        assert_eq!(ask("bytes=10-"), Ok(Some(10..100)));
        assert_eq!(ask("bytes=99-1000"), Ok(Some(99..100)));
        assert_eq!(ask("bytes=0-18446744073709551615"), Ok(Some(0..100)));
        assert_eq!(ask("bytes=-1"), Ok(Some(99..100)));
        assert_eq!(ask("bytes=-1000"), Ok(Some(0..100)));
        assert_eq!(ask("Bytes = 10 - 19"), Ok(Some(10..20)));
    }

    #[test]
    fn a_range_outside_the_file_is_refused() {
        for range in ["bytes=100-", "bytes=100-200", "bytes=-0"] {
            assert_eq!(ask(range), Err(100), "{range}");
        }
    }

    #[test]
    fn any_other_range_is_ignored() {
        for range in [
            "",
            "bytes",
            "bytes=",
            "bytes=-",
            "bytes=5",
            "bytes=20-10",
            "bytes=+1-5",
            "bytes=0-1,5-9",
            "bytes=0-99999999999999999999",
            "seconds=0-1",
        ] {
            assert_eq!(ask(range), Ok(None), "{range}");
        }
    }

    #[test]
    fn a_range_counts_only_for_a_plain_get() {
        let mut headers = HeaderMap::from_iter([(RANGE, "bytes=0-1".parse().unwrap())]);
        let ask = |method, headers: &_| requested(&method, headers, 100).unwrap();
        assert_eq!(ask(Method::GET, &headers), Some(0..2));
        assert_eq!(ask(Method::HEAD, &headers), None);
        headers.insert(IF_RANGE, "\"version\"".parse().unwrap());
        assert_eq!(ask(Method::GET, &headers), None);
    }
}
