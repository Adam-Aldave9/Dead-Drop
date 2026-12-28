use std::net::{Ipv4Addr, Ipv6Addr};

use axum::{
    extract::Request,
    http::{HeaderValue, header::HOST, uri::Authority},
    middleware::Next,
    response::Response,
};

use crate::error::ApiError;

/// Which port a request came through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Port {
    Public,
    Admin,
}

/// Any web page can point its own domain name at this machine, and would then count as one of
/// our own pages. Its requests still name its domain.
pub(crate) async fn refuse_domain_names(
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let hosts = request.headers().get_all(HOST).iter();
    let mut hosts = hosts.map(host_of).chain([in_address(&request)]);
    if hosts.any(|host| host.is_none_or(|host| is_domain_name(&host))) {
        return Err(ApiError::DomainName);
    }
    Ok(next.run(request).await)
}

fn host_of(header: &HeaderValue) -> Option<String> {
    let host = header.to_str().ok()?;
    if host.is_empty() {
        return Some(String::new());
    }
    Some(host.parse::<Authority>().ok()?.host().to_owned())
}

/// Only a request to a proxy has one.
fn in_address(request: &Request) -> Option<String> {
    Some(request.uri().host().unwrap_or_default().to_owned())
}

/// `localhost` and the names of containers have no dot.
fn is_domain_name(host: &str) -> bool {
    let v6 = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'));
    let is_address = match v6 {
        Some(v6) => v6.parse::<Ipv6Addr>().is_ok(),
        None => host.parse::<Ipv4Addr>().is_ok(),
    };
    !is_address && host.contains(['.', '['])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_names_with_a_dot_are_domain_names() {
        for host in [
            "",
            "localhost",
            "node-1",
            "127.0.0.1",
            "[::1]",
            "[::ffff:127.0.0.1]",
        ] {
            assert!(!is_domain_name(host), "{host}");
        }
        for host in [
            "evil.example",
            "localhost.",
            "127.0.0.1.evil.example",
            "127.0.0.1.",
            "0x7f.1",
            "[evil.example]",
        ] {
            assert!(is_domain_name(host), "{host}");
        }
    }

    #[test]
    fn a_host_is_read_without_its_port() {
        for (header, host) in [
            ("", Some("")),
            ("localhost:8090", Some("localhost")),
            ("127.0.0.1:8090", Some("127.0.0.1")),
            ("[::1]:8090", Some("[::1]")),
            ("evil.example:8090", Some("evil.example")),
            ("two hosts", None),
            ("a/b", None),
        ] {
            let header = HeaderValue::from_static(header);
            assert_eq!(host_of(&header).as_deref(), host, "{header:?}");
        }
    }
}
