//! What goes wrong with a request or a fetch, in the words of the log.

use std::{
    error::Error,
    fmt::{self, Display, Formatter},
};

/// What went wrong with a request or a fetch. It is shown as the word that the
/// log has for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trouble {
    /// No connection to an address of the upstream opened, or no address is up.
    NotOpened,
    /// No connection opened in time.
    NotOpenedInTime,
    /// The connection broke before the whole head of a response had arrived.
    Broken,
    /// The head of a response did not arrive in time.
    HeadTimeout,
    /// What the upstream sent is no response that forebay can use.
    BadResponse,
    /// The body of the response came to no end, or cannot be read.
    BodyBroken,
    /// The body of the response stood still for too long.
    BodyTimeout,
    /// The file that the body is read from could not be read, or could not be
    /// written to its end.
    Store,
    /// The client was gone before its response was over.
    ClientLeft,
    /// The client sent nothing of the body of its request for too long.
    ClientTimeout,
    /// The body that the client sent cannot be read.
    ClientBadBody,
}

impl Trouble {
    pub fn word(self) -> &'static str {
        match self {
            Self::NotOpened => "not-opened",
            Self::NotOpenedInTime => "not-opened-in-time",
            Self::Broken => "broken",
            Self::HeadTimeout => "head-timeout",
            Self::BadResponse => "bad-response",
            Self::BodyBroken => "body-broken",
            Self::BodyTimeout => "body-timeout",
            Self::Store => "store",
            Self::ClientLeft => "client-left",
            Self::ClientTimeout => "client-timeout",
            Self::ClientBadBody => "client-bad-body",
        }
    }
}

impl Display for Trouble {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.word())
    }
}

impl Error for Trouble {}
