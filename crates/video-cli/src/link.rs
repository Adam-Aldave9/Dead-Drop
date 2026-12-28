use std::str::FromStr;

use video_types::{OwnerKey, VideoId};

use crate::Gateway;

/// The page of a video, which every node of its cluster has at the same path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VideoLink {
    pub id: VideoId,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("write the link to the page of a video, or its ID of 32 hex digits")]
pub struct InvalidLink;

impl VideoLink {
    pub fn at(&self, gateway: &Gateway) -> String {
        format!("{gateway}/f/{}", self.id)
    }

    /// For the uploader. A browser never sends what follows the `#`.
    pub fn to_manage(&self, gateway: &Gateway, key: &OwnerKey) -> String {
        format!("{}#key={key}", self.at(gateway))
    }
}

/// Reads a link or an ID alone. A link can also have a key after a `#`, which only its owner needs.
impl FromStr for VideoLink {
    type Err = InvalidLink;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let address = text.split_once('#').map_or(text, |(address, _key)| address);
        let id = address.rsplit_once("/f/").map_or(address, |(_, id)| id);
        let id = id.parse().map_err(|_| InvalidLink)?;
        Ok(Self { id })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "00112233445566778899aabbccddeeff";

    #[test]
    fn a_link_is_read_as_it_was_printed() {
        let link = VideoLink {
            id: ID.parse().unwrap(),
        };
        let gateway = "http://127.0.0.1:8080".parse().unwrap();
        let printed = link.at(&gateway);
        assert_eq!(printed, format!("http://127.0.0.1:8080/f/{ID}"));
        let to_manage = link.to_manage(&gateway, &OwnerKey::from_bytes([1; 16]));
        let key = "01".repeat(16);
        assert_eq!(to_manage, format!("{printed}#key={key}"));
        for text in [printed, to_manage, ID.to_owned()] {
            assert_eq!(text.parse(), Ok(link), "{text}");
        }
    }

    #[test]
    fn anything_else_is_no_link() {
        for text in [
            "",
            "talk",
            "http://127.0.0.1:8080/f/",
            "http://127.0.0.1:8080/f/00",
            &format!("http://127.0.0.1:8080/v1/videos/{ID}"),
        ] {
            assert_eq!(text.parse::<VideoLink>(), Err(InvalidLink), "{text}");
        }
    }
}
