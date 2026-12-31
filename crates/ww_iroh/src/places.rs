//! The places connections take, counted against the bounds, and the way to end them.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, MutexGuard};

use iroh::endpoint::IncomingAddr;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use wire_weaver::PeerKey;

use crate::bounds::Bounds;

/// Whom an unproven connection counts for before its key is proved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    /// An IPv4 address.
    V4([u8; 4]),
    /// The /64 network of an IPv6 address: one host has the whole of it.
    V6([u16; 4]),
    /// The key a relay forwards for.
    Relayed([u8; 32]),
    /// A transport this crate knows nothing of: all of its connections count as one sender.
    Other,
}

impl From<IncomingAddr> for Source {
    fn from(address: IncomingAddr) -> Self {
        match address {
            IncomingAddr::Ip(address) => match address.ip().to_canonical() {
                IpAddr::V4(ip) => Self::V4(ip.octets()),
                IpAddr::V6(ip) => {
                    let [a, b, c, d, ..] = ip.segments();
                    Self::V6([a, b, c, d])
                }
            },
            IncomingAddr::Relay { endpoint_id, .. } => Self::Relayed(*endpoint_id.as_bytes()),
            _ => Self::Other,
        }
    }
}

/// No place is free.
#[derive(Debug)]
pub(crate) struct Full;

/// The connections of a link; `C` is the handle of one.
pub(crate) struct Places<C>(Mutex<Table<C>>);

struct Table<C> {
    next: u64,
    rows: BTreeMap<u64, Row<C>>,
}

struct Row<C> {
    source: Source,
    /// Once the handshake proved it.
    peer: Option<(PeerKey, C)>,
    /// Once the gate said yes: the places of the peer's streams that wait for their opening, shared by its connections.
    let_in: Option<Arc<Semaphore>>,
    cut: CancellationToken,
}

impl<C> Row<C> {
    fn is_of(&self, key: PeerKey) -> bool {
        self.peer.as_ref().is_some_and(|(k, _)| *k == key)
    }
}

impl<C> Table<C> {
    fn count(&self, which: impl Fn(&Row<C>) -> bool) -> usize {
        self.rows.values().filter(|row| which(row)).count()
    }
}

impl<C> Default for Places<C> {
    fn default() -> Self {
        Self(Mutex::new(Table {
            next: 0,
            rows: BTreeMap::new(),
        }))
    }
}

impl<C: Clone> Places<C> {
    fn table(&self) -> MutexGuard<'_, Table<C>> {
        self.0.lock().expect("no thread panics while it holds the places")
    }

    /// A place for an unproven connection from `source`, ended with `stop`.
    pub(crate) fn enter(
        self: &Arc<Self>,
        source: Source,
        b: &Bounds,
        stop: &CancellationToken,
    ) -> Result<Place<C>, Full> {
        let mut table = self.table();
        if table.count(|r| r.let_in.is_some()) >= usize::from(b.connections_max)
            || table.count(|r| r.let_in.is_none()) >= usize::from(b.unproven_max)
            || table.count(|r| r.let_in.is_none() && r.source == source) >= usize::from(b.unproven_per_peer_max)
        {
            return Err(Full);
        }
        let id = table.next;
        table.next += 1;
        let cut = stop.child_token();
        table.rows.insert(
            id,
            Row {
                source,
                peer: None,
                let_in: None,
                cut: cut.clone(),
            },
        );
        Ok(Place {
            places: Arc::clone(self),
            id,
            cut,
        })
    }

    /// How many connections are unproven.
    pub(crate) fn unproven(&self) -> usize {
        self.table().count(|r| r.let_in.is_none())
    }

    /// The connections that were let in.
    pub(crate) fn let_in(&self) -> Vec<(PeerKey, C)> {
        self.table()
            .rows
            .values()
            .filter(|r| r.let_in.is_some())
            .filter_map(|r| r.peer.clone())
            .collect()
    }

    /// Ends every connection whose proved key `which` names, let in or not: how many.
    pub(crate) fn end_where(&self, which: impl Fn(&PeerKey) -> bool) -> usize {
        // `which` is the program's: it runs outside the lock, on keys taken after the program's change
        let known: Vec<_> = self
            .table()
            .rows
            .values()
            .filter_map(|r| r.peer.as_ref().map(|(k, _)| (*k, r.cut.clone())))
            .collect();
        known
            .iter()
            .filter(|(key, _)| which(key))
            .inspect(|(_, cut)| cut.cancel())
            .count()
    }
}

/// One connection's place, free again when dropped.
pub(crate) struct Place<C: Clone> {
    places: Arc<Places<C>>,
    id: u64,
    /// Cancelled when the program ends the peer or stops the link.
    pub(crate) cut: CancellationToken,
}

impl<C: Clone> Place<C> {
    /// The handshake proved `key`. From here on the program can end the connection by its key.
    pub(crate) fn proved(&self, key: PeerKey, connection: &C, b: &Bounds) -> Result<(), Full> {
        let mut table = self.places.table();
        if table.count(|r| r.let_in.is_none() && r.is_of(key)) >= usize::from(b.unproven_per_peer_max) {
            return Err(Full);
        }
        if let Some(row) = table.rows.get_mut(&self.id) {
            row.peer = Some((key, connection.clone()));
        }
        Ok(())
    }

    /// The gate let `key` in: a place among those let in, with the places of its streams' openings.
    pub(crate) fn let_in(&self, key: PeerKey, b: &Bounds) -> Result<Arc<Semaphore>, Full> {
        let mut table = self.places.table();
        if table.count(|r| r.let_in.is_some()) >= usize::from(b.connections_max)
            || table.count(|r| r.let_in.is_some() && r.is_of(key)) >= usize::from(b.connections_per_peer_max)
        {
            return Err(Full);
        }
        let shared = table
            .rows
            .values()
            .filter(|r| r.is_of(key))
            .find_map(|r| r.let_in.clone());
        let openings = shared.unwrap_or_else(|| Arc::new(Semaphore::new(usize::from(b.openings_per_peer_max))));
        if let Some(row) = table.rows.get_mut(&self.id) {
            row.let_in = Some(Arc::clone(&openings));
        }
        Ok(openings)
    }
}

impl<C: Clone> Drop for Place<C> {
    fn drop(&mut self) {
        // the row goes after the lock is free: it may hold the last handle of a connection
        let row = self.places.table().rows.remove(&self.id);
        drop(row);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: PeerKey = PeerKey([1; 32]);
    const B: PeerKey = PeerKey([2; 32]);

    fn at(address: &str) -> Source {
        IncomingAddr::Ip(address.parse().expect("a socket address")).into()
    }

    #[test]
    fn a_sender_is_its_ipv4_address_or_its_ipv6_network() {
        assert_eq!(at("192.0.2.1:1"), at("192.0.2.1:2"));
        assert_ne!(at("192.0.2.1:1"), at("192.0.2.2:1"));
        assert_eq!(at("[2001:db8:0:1::1]:1"), at("[2001:db8:0:1:ffff::2]:1"));
        assert_ne!(at("[2001:db8:0:1::1]:1"), at("[2001:db8:0:2::1]:1"));
        assert_eq!(
            at("[::ffff:192.0.2.1]:1"),
            at("192.0.2.1:1"),
            "IPv4 in IPv6 is the same sender"
        );
    }

    #[test]
    fn a_key_has_its_share_of_unproven_places_from_all_its_addresses() {
        let (places, stop) = (Arc::new(Places::default()), CancellationToken::new());
        let b = Bounds {
            unproven_per_peer_max: 1,
            ..Bounds::DEFAULT
        };
        let enter = |address| {
            places
                .enter(at(address), &b, &stop)
                .expect("a place of its own address")
        };
        let (first, second, other) = (enter("192.0.2.1:1"), enter("192.0.2.2:1"), enter("192.0.2.3:1"));
        first.proved(A, &(), &b).expect("the first of its key");
        assert!(second.proved(A, &(), &b).is_err(), "the same key from another address");
        other.proved(B, &(), &b).expect("another key");
        drop(first);
        second.proved(A, &(), &b).expect("the first place is free");
    }

    #[test]
    fn the_connections_of_a_key_share_the_places_of_its_openings() {
        let (places, stop) = (Arc::new(Places::default()), CancellationToken::new());
        let b = Bounds::DEFAULT;
        let let_in = |key| {
            let place = places.enter(Source::Other, &b, &stop).expect("a place");
            place.proved(key, &(), &b).expect("a place of the key");
            let openings = place.let_in(key, &b).expect("let in");
            (place, openings)
        };
        let (first, second, other) = (let_in(A), let_in(A), let_in(B));
        assert!(Arc::ptr_eq(&first.1, &second.1), "two connections of one key");
        assert!(!Arc::ptr_eq(&first.1, &other.1), "another key has places of its own");
    }
}
