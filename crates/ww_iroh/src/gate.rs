//! Who is let in: the [`Gate`] a program gives, and what became of its questions.

use core::fmt;
use core::future::Future;
use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use subtle::ConstantTimeEq;
use wire_weaver::PeerKey;

/// Why a gate could not decide.
pub type GateError = Box<dyn std::error::Error + Send + Sync>;

/// What a gate says to a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyAnswer {
    /// The key is let in. A first message, if one comes, is not read.
    Yes,
    /// The key is refused.
    No,
    /// The first message decides.
    AskMessage,
}

/// What a gate says to a first message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    /// The peer is let in.
    Yes,
    /// The peer is refused.
    No,
}

/// Decides who is let in. The program gives it; the peer reaches nothing of the API before its yes.
///
/// It is asked once for each connection and holds its own state: a list of keys, or a secret with the time it ends.
/// An error, a panic and an answer that takes longer than `Bounds::unproven_wait` refuse.
///
/// A change of that state counts for new connections. End those it no longer lets in with [`Link::end_where`] after the
/// change: every connection is then either asked after the change or ended.
///
/// [`Link::end_where`]: crate::Link::end_where
pub trait Gate: Send + Sync + 'static {
    /// Decides by the key the handshake proved.
    fn by_key(&self, key: &PeerKey) -> impl Future<Output = Result<KeyAnswer, GateError>> + Send;

    /// Decides by the first message, asked after [`KeyAnswer::AskMessage`]. It refuses unless the gate has its own.
    ///
    /// `message` is what the peer sent, at most `Bounds::first_message_max` long and never empty. Compare a secret with
    /// [`same_secret`].
    fn by_message(&self, key: &PeerKey, message: &[u8]) -> impl Future<Output = Result<Answer, GateError>> + Send {
        let _ = (key, message);
        async { Ok(Answer::No) }
    }

    /// Told of each refused key after its connection was closed, for the program's log. The peer learns nothing of
    /// `why`. A key costs nothing to make, so whatever keeps these needs a limit.
    fn refused(&self, key: &PeerKey, why: &Refused) {
        let _ = (key, why);
    }
}

/// Why a peer was not let in.
#[derive(Debug)]
#[non_exhaustive]
pub enum Refused {
    /// The gate said no to the key.
    ByKey,
    /// The gate said no to the first message.
    ByMessage,
    /// The time to be let in ran out.
    Late,
    /// The first message was empty or was broken off.
    Malformed,
    /// The first message was longer than `Bounds::first_message_max`.
    TooLong,
    /// The gate could not decide.
    GateFailed(GateError),
    /// The gate panicked.
    GatePanicked,
    /// The program ended the key, or stopped the link, before the gate decided.
    Ended,
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ByKey => "the gate refused the key",
            Self::ByMessage => "the gate refused the first message",
            Self::Late => "the time to be let in ran out",
            Self::Malformed => "the first message was empty or broken off",
            Self::TooLong => "the first message was too long",
            Self::GateFailed(_) => "the gate could not decide",
            Self::GatePanicked => "the gate panicked",
            Self::Ended => "the peer was ended before it was let in",
        })
    }
}

impl std::error::Error for Refused {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::GateFailed(e) => Some(&**e),
            _ => None,
        }
    }
}

/// Asks the gate for `question`: its error and its panic refuse.
pub(crate) async fn ask<T>(question: impl Future<Output = Result<T, GateError>>) -> Result<T, Refused> {
    match AssertUnwindSafe(question).catch_unwind().await {
        Ok(answer) => answer.map_err(Refused::GateFailed),
        Err(_panic) => Err(Refused::GatePanicked),
    }
}

/// Whether two secrets are the same, compared in a time that depends on their length only.
///
/// The length itself is not hidden: use secrets of one fixed length.
#[must_use]
pub fn same_secret(a: &[u8], b: &[u8]) -> bool {
    a.ct_eq(b).into()
}
