//! The transport as its own far end (ADR-0051): the session stands in for
//! Kinesis at the endpoint's authority, holding the transport's stream, and
//! takes the one put.

use std::net::TcpListener;

use net::Endpoint;
use transport::error::{Result, protocol_error};
use transport::listening::Listening;
use transport::loopback::{FarEnd, LOOPBACK_TIMEOUT, Loopback};
use transport::{ArrivalIdentity, Configured, Transport, socket};

use crate::{Event, KinesisTransport, ceiling};

impl KinesisTransport {
    /// Both ends on this machine: the session stands in for Kinesis on an
    /// ephemeral local port, one stream and one access key ID the near end
    /// signs as, the loopback timeout on both sides. The far end takes
    /// every request until it is handed what admits one
    /// ([`KinesisTransport::admitting`]).
    #[must_use]
    pub fn loopback() -> Self {
        Self::new("http://127.0.0.1:0", "eu-north-1", "orders")
            .with_access_key("AKID")
            .keyed_by("loopback")
            .timing_out_after(LOOPBACK_TIMEOUT)
    }

    /// A fresh near end aimed at the session at `address`, signing as this
    /// transport does, with its stream and partition key.
    fn aimed_at(&self, address: &str) -> Self {
        let mut near = Self::new(format!("http://{address}"), &self.region, &self.stream)
            .with_access_key(&self.access_key)
            .keyed_by(&self.partition_key);
        near.presenting.clone_from(&self.presenting);
        match self.timeout {
            Some(timeout) => near.timing_out_after(timeout),
            None => near,
        }
    }
}

impl Loopback for KinesisTransport {
    fn arrival_identity(&self) -> ArrivalIdentity {
        ArrivalIdentity::Unnamed(
            "the broker delivers it and names no sender; the peer is the broker",
        )
    }

    fn ceiling(&self) -> Option<usize> {
        Some(ceiling())
    }

    /// The session, bound at the endpoint's authority — `127.0.0.1:0` for
    /// the loopback — holding this transport's stream.
    fn far_end(&self) -> Result<Box<dyn FarEnd>> {
        let mut session = self.session();
        Ok(Box::new(Listening::new(
            move |listener: &TcpListener| match session.serve_one(listener)? {
                Event::Put(arrived) => Ok(arrived),
                other => Err(protocol_error(format!("{other:?} where a put was due"))),
            },
            socket::bind_tcp(&Endpoint::parse(&self.endpoint)?.address())?,
        )))
    }

    fn send_to(&self, address: &str, payload: &[u8]) -> Result<()> {
        self.aimed_at(address).send("", payload)
    }
}
