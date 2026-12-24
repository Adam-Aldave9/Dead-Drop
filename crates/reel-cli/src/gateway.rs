use std::{fmt, str::FromStr};

use hyper::{Uri, header::HeaderValue, http};

/// The address of a Reel node, such as `http://127.0.0.1:8080`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gateway {
    host: String,
    port: u16,
}

/// At least one gateway of the same cluster. As text, commas stand between them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gateways(Vec<Gateway>);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("each address must look like http://127.0.0.1:8080")]
pub struct InvalidGateway;

impl Gateways {
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Gateway> {
        self.0.iter()
    }

    /// Starts again with the first one after the last one.
    pub(crate) fn turn(&self, turn: usize) -> &Gateway {
        &self.0[turn % self.0.len()]
    }
}

impl fmt::Display for Gateways {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let gateways: Vec<_> = self.iter().map(Gateway::to_string).collect();
        f.write_str(&gateways.join(","))
    }
}

impl FromStr for Gateways {
    type Err = InvalidGateway;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let gateways = text.split(',').map(|gateway| gateway.trim().parse());
        Ok(Self(gateways.collect::<Result<_, _>>()?))
    }
}

impl Gateway {
    /// Without the brackets that an IPv6 address has in a URL.
    pub(crate) fn host(&self) -> &str {
        self.host.trim_start_matches('[').trim_end_matches(']')
    }

    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    pub(crate) fn authority(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    pub(crate) fn host_header(&self) -> Result<HeaderValue, http::Error> {
        Ok(HeaderValue::try_from(self.authority())?)
    }
}

impl fmt::Display for Gateway {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "http://{}", self.authority())
    }
}

impl FromStr for Gateway {
    type Err = InvalidGateway;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let uri: Uri = text.parse().map_err(|_| InvalidGateway)?;
        let authority = uri.authority().ok_or(InvalidGateway)?;
        let only_an_address = uri.path_and_query().is_none_or(|path| path == "/");
        if uri.scheme_str() != Some("http") || authority.host().is_empty() || !only_an_address {
            return Err(InvalidGateway);
        }
        let gateway = Self {
            host: authority.host().to_owned(),
            port: authority.port_u16().unwrap_or(80),
        };
        // Differs if there is a user name, or a port that is not a number up to 65535.
        if authority.as_str() != gateway.host && authority.as_str() != gateway.authority() {
            return Err(InvalidGateway);
        }
        Ok(gateway)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_is_split_into_host_and_port() {
        for (text, host, port, shown) in [
            ("http://127.0.0.1:8080", "127.0.0.1", 8080, None),
            (
                "http://localhost:8080/",
                "localhost",
                8080,
                Some("http://localhost:8080"),
            ),
            ("http://[::1]:8080", "::1", 8080, None),
            (
                "http://reel.local",
                "reel.local",
                80,
                Some("http://reel.local:80"),
            ),
        ] {
            let gateway: Gateway = text.parse().unwrap();
            assert_eq!((gateway.host(), gateway.port()), (host, port));
            assert_eq!(gateway.to_string(), shown.unwrap_or(text));
        }
    }

    #[test]
    fn anything_else_is_refused() {
        for text in [
            "",
            "127.0.0.1:8080",
            "localhost",
            "https://localhost:8080",
            "http://",
            "http://localhost:8080/v1",
            "http://localhost:8080?page=1",
            "http://localhost:99999",
            "http://localhost:",
            "http://user@localhost:8080",
        ] {
            assert_eq!(text.parse::<Gateway>(), Err(InvalidGateway), "{text}");
        }
    }

    #[test]
    fn several_addresses_take_turns() {
        let gateways: Gateways = "http://a:1, http://b:2".parse().unwrap();
        assert_eq!(gateways.to_string(), "http://a:1,http://b:2");
        let hosts = [0, 1, 2].map(|turn| gateways.turn(turn).host());
        assert_eq!(hosts, ["a", "b", "a"]);
        for text in ["", ",", "http://a:1,", "http://a:1,b:2"] {
            assert_eq!(text.parse::<Gateways>(), Err(InvalidGateway), "{text}");
        }
    }
}
