//! `profile_url` infers the format from the URL's path only, and its error
//! names the redacted URL, never the user name, password or query (#1499).
//!
//! A URL without an extension is read as CSV, so its request is sent to a
//! closed local port and refused; an unknown extension fails before any
//! request.

use dataprof::Profiler;

/// What the password and the query hold in every case: neither may appear in
/// an error, in any letter case.
const SECRET: &str = "sentinelpw";
const QUERY: &str = "sentinelquery";

#[test]
fn unknown_format_error_shows_no_credentials() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let cases = [
        // The issue: no path, so the old code read the authority as the file.
        (
            "no path",
            format!("http://audit_user:fake.{SECRET}@localhost:9?token={QUERY}"),
        ),
        (
            "no path, several dots",
            format!("http://user:a.b.c.{SECRET}@localhost:9#{QUERY}"),
        ),
        (
            "root path",
            format!("http://user:pw.{SECRET}@localhost:9/?token={QUERY}"),
        ),
        (
            "path without extension",
            format!("http://user:pw.{SECRET}@localhost:9/data?token={QUERY}"),
        ),
        (
            "unknown extension",
            format!("http://user:pw.{SECRET}@localhost:9/data.xyz?token={QUERY}"),
        ),
        // Not a valid URL, but a pasted one: the path then holds part of the
        // password, so only the redacted error keeps it out.
        (
            "unencoded / in the password",
            format!("http://user:pa/ss.{SECRET}@localhost:9"),
        ),
        (
            "percent-encoded @ in the password",
            format!("http://user:p%40w.{SECRET}@localhost:9?token={QUERY}"),
        ),
    ];
    let mut wrong = Vec::new();
    for (case, url) in &cases {
        match rt.block_on(Profiler::new().profile_url(url)) {
            Ok(_) => wrong.push(format!("{case}: profiled, expected a format error")),
            Err(error) => {
                let text = error.to_string();
                let lower = text.to_lowercase();
                if lower.contains(SECRET) || lower.contains(QUERY) {
                    wrong.push(format!("{case}: leaks a credential: {text}"));
                }
                // Without an extension the URL is read as CSV, so the request
                // is sent and refused; only an unknown extension stops first,
                // and its error names the URL as `redact_url` gives it.
                let expected = match *case {
                    "unknown extension" => {
                        "of http://***@localhost:9/data.xyz?*** from its path. Use .format()"
                    }
                    "unencoded / in the password" => "of http://*** from its path. Use .format()",
                    _ => "HTTP request failed",
                };
                if !text.contains(expected) {
                    wrong.push(format!("{case}: expected {expected:?}: {text}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_csv_path_still_infers_csv() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // Port 9 is closed, so the request fails after the format was inferred.
    let url = format!("http://user:pw.{SECRET}@127.0.0.1:9/data.csv?token={QUERY}");
    let text = rt
        .block_on(Profiler::new().profile_url(&url))
        .expect_err("nothing listens on port 9")
        .to_string();
    let lower = text.to_lowercase();
    assert!(
        text.contains("HTTP request failed"),
        "expected a request error, so CSV was inferred: {text}"
    );
    assert!(
        !lower.contains(SECRET) && !lower.contains(QUERY),
        "leaks a credential: {text}"
    );
}

/// A password holding an unencoded '/', '?' or '#' right after a user name and
/// a `:` leaves an authority that reads as a host and port (`user:1234`), so
/// neither the user name nor the password may reach the error on any route.
#[test]
fn a_password_with_an_unencoded_delimiter_reaches_no_error() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let user = "sentineluser";
    let mut wrong = Vec::new();
    for shape in ["1234/", "123456/", "/", "p]a/", "12?", "12#"] {
        for suffix in ["", "/data.xyz", "/data.csv", "/data.parquet?token=x"] {
            let url = format!("http://{user}:{shape}{SECRET}@localhost:9{suffix}");
            match rt.block_on(Profiler::new().profile_url(&url)) {
                Ok(_) => wrong.push(format!("{url}: profiled, expected an error")),
                Err(error) => {
                    let lower = error.to_string().to_lowercase();
                    if lower.contains(user) || lower.contains(SECRET) {
                        wrong.push(format!("{url}: leaks a credential: {error}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A user name that starts with a `[` opens no IPv6 literal, so the `:` after
/// it still starts a password, and neither may reach the error on any route
/// (#1508).
#[test]
fn a_bracket_that_opens_no_address_reaches_no_error() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let user = "sentineluser";
    let mut wrong = Vec::new();
    for shape in ["pw/", "1234/", "12?", "12#", "p]a/", "]/"] {
        for suffix in ["", "/data.xyz", "/data.csv", "/data.parquet?token=x"] {
            let url = format!("http://[{user}:{shape}{SECRET}@localhost:9{suffix}");
            match rt.block_on(Profiler::new().profile_url(&url)) {
                Ok(_) => wrong.push(format!("{url}: profiled, expected an error")),
                Err(error) => {
                    let lower = error.to_string().to_lowercase();
                    if lower.contains(user) || lower.contains(SECRET) {
                        wrong.push(format!("{url}: leaks a credential: {error}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
