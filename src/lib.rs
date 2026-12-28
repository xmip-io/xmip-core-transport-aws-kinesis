#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    warn(
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        reason = "reads bytes a Party sent: a length or offset that does not fit is refused, \
                  never a panic; a test indexes what it checked, and its panic is its failure"
    )
)]

//! Streams that arrive as records on a Kinesis data stream. One record is
//! one Stream, its sequence number kept beside it.
//!
//! Kinesis is the event log of every organization that lives in AWS, and
//! its JSON API is three calls a Location makes: put a record on a stream,
//! ask for an iterator over a shard at a position, take records with it. A
//! Receive Location reads its shard on from where it last stopped and hands
//! each record on as a Stream; a Send Location puts a Stream as one record.
//! Both are Signature Version 4 over plain HTTP/1.1 on a socket —
//! `https://` with the `tls` feature, which is the http technology's TLS
//! (ADR-0033).
//!
//! ```text
//! client.rs       Xmip's side: put a record, get an iterator, get records
//! reading.rs      the place on the shard, and how a verdict moves it
//! session.rs      the far end a test or the System Tests run on loopback
//! declaration.rs  what a Location is configured with, declared once, and
//!                 the scheme its address is written with
//! configured.rs   how a Location is configured through that declaration,
//!                 and the origin a record is written with
//! loopback.rs     the transport as its own far end, through that session
//! ```
//!
//! The endpoint, HTTP itself and the judgment of an answer come from the
//! http technology; what Signature Version 4 asks of a request and the
//! JSON 1.1 protocol from the AWS crate, where [`KINESIS`] names this
//! service to it (ADR-0044). Each request is signed by the presenter of the
//! identity the Location is handed — xmip-core-authenticate-aws-sigv4's,
//! handed in by the build — and a far end admits through the admission it
//! is handed (`http::signed`; ADR-0068, amendment 2026-12-04): nothing here
//! computes a signature. Until 2026-09-14 the signer came from the aws-sqs
//! technology, a sideways import the record forbids, and JSON 1.1 was this
//! crate's own until the owner's ruling of 2026-09-22 put what AWS speaks
//! in the AWS crate. Until 2026-12-04 the signer was `aws::sigv4`, both
//! sides.
//!
//! A record is bytes, base64 on the wire, one mebibyte at most:
//! [`ceiling`]. A shard is read, never consumed — Kinesis keeps records for
//! its retention period whoever has read them — so the transport keeps its
//! own place, the last sequence number the runtime accepted after its whole
//! receive cycle or refused for good, and asks for the records after it
//! next time. The place moves only contiguously: a record whose cycle
//! failed and what followed it are read again. Nothing is claimed;
//! [`Transport::claims`] answers `None`. The origin URI is
//! `aws-kinesis://stream/shard/sequence`, under the scheme that is the
//! technology's name. A send target is a stream name, or empty for this
//! transport's own.
//!
//! The transport is its own far end (ADR-0051): its `Loopback` stands the
//! session up at the endpoint's authority and takes the one put.
//!
//! **Built with its `declaration` feature alone** the crate is
//! [`declaration`] and [`SHARD`], which its `shard` defaults to.

#[cfg(feature = "default")]
pub mod client;
#[cfg(feature = "default")]
mod configured;
#[cfg(feature = "declaration")]
pub mod declaration;
#[cfg(feature = "default")]
mod loopback;
#[cfg(feature = "default")]
mod reading;
#[cfg(feature = "default")]
pub mod session;

#[cfg(feature = "default")]
use std::sync::Arc;
#[cfg(feature = "default")]
use std::time::Duration;

#[cfg(feature = "default")]
use aws::json;
#[cfg(feature = "default")]
pub use client::{Client, MAX_RECORDS, Position, Record};
#[cfg(feature = "default")]
use http::endpoint::Connections;
#[cfg(feature = "default")]
use net::ceiling;
#[cfg(feature = "default")]
use reading::Reading;
#[cfg(feature = "default")]
pub use session::{Event, Session};
#[cfg(feature = "default")]
use transport::admit::Admit;
#[cfg(feature = "default")]
use transport::error::Result;
#[cfg(feature = "default")]
use transport::{Arrived, Directions, Transport};

/// Kinesis as the JSON 1.1 protocol names it: the prefix of every target,
/// and the exceptions that say come back — a shard's throughput, the
/// account's limit, the key service's throttle, a failure of its own.
#[cfg(feature = "default")]
pub const KINESIS: json::Service = json::Service {
    name: "Kinesis",
    target: "Kinesis_20131202",
    repeatable: &[
        "ProvisionedThroughputExceededException",
        "LimitExceededException",
        "KMSThrottlingException",
        "InternalFailure",
    ],
};

/// The largest record Kinesis carries: one mebibyte.
#[cfg(feature = "default")]
#[must_use]
pub const fn ceiling() -> usize {
    1024 * 1024
}

/// The one shard a stream opens with, and the one the session holds: what
/// the declaration's `shard` defaults to, so built with it.
#[cfg(feature = "declaration")]
pub const SHARD: &str = "shardId-000000000000";

/// A data stream and its shard, as a Location puts records on it and
/// reads them on.
#[cfg(feature = "default")]
pub struct KinesisTransport {
    endpoint: String,
    region: String,
    stream: String,
    shard: String,
    access_key: String,
    partition_key: String,
    reading: Reading,
    timeout: Option<Duration>,
    /// The connections kept to the service, shared by every client this
    /// makes.
    connections: Connections,
    /// The identity each request is signed by, the secret a Location names
    /// read at each request (ADR-0019, amendment 2026-10-29; ADR-0015,
    /// amendment 2026-11-25); unsigned where none is handed.
    presenting: Option<transport::Presenting>,
    /// What the far end this transport stands admits each request
    /// through; none takes every request.
    admit: Option<Arc<dyn Admit>>,
}

#[cfg(feature = "default")]
impl std::fmt::Debug for KinesisTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KinesisTransport")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("stream", &self.stream)
            .field("shard", &self.shard)
            .field("access_key", &self.access_key)
            .field("partition_key", &self.partition_key)
            .field("reading", &self.reading)
            .field("timeout", &self.timeout)
            .field("presenting", &self.presenting)
            .field("admitting", &self.admit.is_some())
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "default")]
impl KinesisTransport {
    /// Speak to the Kinesis endpoint at `endpoint` — `https://kinesis.
    /// <region>.amazonaws.com` at AWS, `http://host:port` for a
    /// stand-in — in `region`, about `stream`, on its first shard.
    #[must_use]
    pub fn new(endpoint: impl Into<String>, region: &str, stream: &str) -> Self {
        Self {
            endpoint: endpoint.into(),
            region: region.to_string(),
            stream: stream.to_string(),
            shard: SHARD.to_string(),
            access_key: String::new(),
            partition_key: "xmip".to_string(),
            reading: Reading::default(),
            timeout: None,
            connections: Connections::new(),
            presenting: None,
            admit: None,
        }
    }

    /// Sign as this access key ID.
    #[must_use]
    pub fn with_access_key(mut self, access_key: &str) -> Self {
        self.access_key = access_key.to_string();
        self
    }

    /// The far end this transport stands ([`KinesisTransport::session`])
    /// admits each request through `admit`; one handed none takes every
    /// request, as an open stream does.
    #[must_use]
    pub fn admitting(mut self, admit: Arc<dyn Admit>) -> Self {
        self.admit = Some(admit);
        self
    }

    /// Read this shard rather than the first.
    #[must_use]
    fn on_shard(mut self, shard: &str) -> Self {
        self.shard = shard.to_string();
        self
    }

    /// Put records under this partition key — what decides their shard.
    #[must_use]
    fn keyed_by(mut self, partition_key: &str) -> Self {
        self.partition_key = partition_key.to_string();
        self
    }

    /// The client this transport speaks through, signing by the identity
    /// it is handed, its secret read as each request is signed.
    ///
    /// # Errors
    /// Where the endpoint is not an HTTP URL. A request's signing fails as
    /// it is made, in words (`http::signed::Signer::sign`).
    pub fn client(&self) -> Result<Client> {
        let presenting = self.presenting.clone();
        let client = Client::new(&self.endpoint, &self.region, &self.access_key, presenting)?;
        Ok(client
            .sharing(self.connections.clone())
            .timing_out_after(self.timeout))
    }

    /// A far end that holds this transport's stream and admits each request
    /// through what this transport is handed
    /// ([`KinesisTransport::admitting`]), for a test or the System Tests to
    /// run on loopback.
    #[must_use]
    pub fn session(&self) -> Session {
        Session::new(&self.region, self.admit.clone())
            .with_stream(&self.stream)
            .timing_out_after(self.timeout)
    }

    /// The sequence number of the last record accepted, where one has been.
    #[must_use]
    pub fn position(&self) -> Option<String> {
        self.reading.position.at()
    }

    /// The stream a target names, or this transport's own where it names
    /// none (`transport::destination::named`).
    fn resolve<'a>(&'a self, target: &'a str) -> &'a str {
        transport::destination::named(target).unwrap_or(&self.stream)
    }
}

#[cfg(feature = "default")]
impl Transport for KinesisTransport {
    fn name(&self) -> &'static str {
        "aws-kinesis"
    }

    fn directions(&self) -> Directions {
        Directions::BOTH
    }

    fn checkpoint_scope(&self) -> Option<Vec<String>> {
        Some(vec![
            "kinesis".into(),
            self.endpoint.clone(),
            self.region.clone(),
            self.stream.clone(),
            self.shard.clone(),
        ])
    }
    fn restore_position(&self, position: &str) -> Result<()> {
        if position.is_empty()
            || position.len() > 129
            || !position.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(transport::TransportError::permanent(
                "invalid Kinesis position",
            ));
        }
        self.reading.keep(None);
        self.reading.position.set(Some(position.to_string()));
        Ok(())
    }
    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Ordered("a cursor moves only contiguously")
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Polled("a GetRecords returns at once with what the shard holds")
    }

    /// Every record after the last one accepted, the oldest held where none
    /// has been, each whole. A shard is never consumed: what a verdict
    /// moves is this transport's own place — on
    /// [`transport::Verdict::Accepted`] to the record, where it stands at
    /// the one before; on `Refused` the same, as a shard has no place to
    /// reject a record into and a refused one is not read again; on
    /// `Failed` nowhere, so the next receive reads the failed record and
    /// what followed it again.
    fn receive_up_to(&self, most: usize) -> Result<Vec<Arrived>> {
        let most = u16::try_from(most).map_or(MAX_RECORDS, |most| most.min(MAX_RECORDS));
        let client = self.client()?;
        let position = self.reading.position.at();
        // The iterator the last read handed back, where it is still good;
        // a new one from the position where it is missing or failed —
        // expired after five minutes unused, or its shard gone, which is
        // why a kept iterator's failure is dropped here and not returned.
        let kept = self
            .reading
            .taken()
            .and_then(|iterator| client.get_records(&iterator, most).ok());
        let (records, mut next) = if let Some(read) = kept {
            read
        } else {
            let from = position
                .as_deref()
                .map_or(Position::Oldest, Position::After);
            let iterator = client.shard_iterator(&self.stream, &self.shard, from)?;
            client.get_records(&iterator, most)?
        };
        if records.is_empty() {
            self.reading.keep(next);
            return Ok(Vec::new());
        }
        // The iterator is kept by the last record's acceptance, not here.
        let mut after = position;
        let mut arrived = Vec::with_capacity(records.len());
        let mut records = records.into_iter().peekable();
        while let Some(record) = records.next() {
            let sequence_number = record.sequence_number;
            let origin = configured::origin(&self.stream, &self.shard, &sequence_number);
            let kept = if records.peek().is_none() {
                next.take()
            } else {
                None
            };
            // The position before this record moves into its
            // acknowledgement; this one's becomes the next record's.
            let acknowledgement =
                self.reading
                    .acknowledgement(after, sequence_number.clone(), kept);
            arrived.push(
                Arrived::whole(origin, record.data, acknowledgement)
                    .with_position(sequence_number.clone())
                    .with_record(&[
                        "kinesis",
                        &self.endpoint,
                        &self.region,
                        &self.stream,
                        &self.shard,
                        &sequence_number,
                    ])
                    .detected(),
            );
            after = Some(sequence_number);
        }
        Ok(arrived)
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Gathered(
            "one Kinesis record carries the whole body, signed with its digest",
        )
    }

    fn taking(&self) -> transport::Taking {
        transport::Taking::Whole("a GetRecords answers each record whole inside its JSON")
    }

    fn send_from(&self, target: &str, outgoing: transport::Outgoing<'_>) -> Result<()> {
        ceiling::within(outgoing.len(), ceiling(), "one Kinesis record carries")?;
        let bytes: &[u8] = &outgoing.gather()?;
        self.client()?
            .put_record(self.resolve(target), &self.partition_key, bytes)
            .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::fixture;
    use std::assert_matches;
    use transport::loopback::Loopback;
    use transport::secured::Kept;
    use transport::socket;
    use transport::{Configured, Taken};
    use xcore::settings::Applies;

    /// Both ends of one stream, the near end presenting `secret` by the
    /// capability's stand-in and the far end admitting what it presents
    /// (ADR-0068).
    fn node(endpoint: &str, secret: &str) -> KinesisTransport {
        let kept = Arc::new(Kept::default());
        kept.set("partner-x.kinesis", xcore::SecretKind::Password, secret);
        let gate = fixture::admitting(aws::signing::OWN[0], "AKID", secret);
        KinesisTransport::new(endpoint, "eu-north-1", "orders")
            .with_access_key("AKID")
            .admitting(gate)
            .keyed_by("probe")
            .timing_out_after(Duration::from_secs(2))
            .presenting(kept.presenting_in("partner-x.kinesis", aws::signing::OWN))
            .expect("presents its secret")
    }

    #[test]
    fn a_replacement_reader_restores_the_published_position() {
        let reader = node("http://broker", "secret");
        let position = "12345678901234567890123456789012345678901234567890";
        assert!(reader.checkpoint_scope().is_some());
        reader.restore_position(position).expect("restore");
        assert!(reader.restore_position("invalid").is_err());
        assert_eq!(reader.position().as_deref(), Some(position));
    }

    #[test]
    fn a_send_location_puts_to_its_stream_and_a_target_naming_another_wins() {
        use xcore::settings::given;
        let location = "aws-kinesis://kinesis.eu-north-1.amazonaws.com";
        let given = [given("region", "eu-north-1"), given("stream", "orders")];
        let sent = KinesisTransport::open(location, Applies::Send, &given).expect("built");
        assert_eq!(
            sent.resolve(KinesisTransport::own_target(location)),
            "orders"
        );
        assert_eq!(sent.resolve("invoices"), "invoices");
    }

    #[test]
    fn kinesis_declares_its_settings_and_reads_through_them() {
        use xcore::settings::given;
        KinesisTransport::SETTINGS.assert_sound();
        let endpoint = "https://kinesis.eu-north-1.amazonaws.com";
        let received = KinesisTransport::open(
            endpoint,
            Applies::Receive,
            &[given("region", "eu-north-1"), given("stream", "orders")],
        )
        .expect("built");
        assert_eq!(received.endpoint, endpoint);
        assert_eq!(
            (received.region.as_str(), received.stream.as_str()),
            ("eu-north-1", "orders")
        );
        assert_eq!(received.shard, SHARD);
        let sent = KinesisTransport::open(
            endpoint,
            Applies::Send,
            &[
                given("region", "eu-north-1"),
                given("stream", "orders"),
                given("partition_key", "customer"),
                given("timeout", "5s"),
            ],
        )
        .expect("built");
        assert_eq!(sent.partition_key, "customer");
        assert_eq!(sent.timeout, Some(Duration::from_secs(5)));
        let Err(refused) =
            KinesisTransport::open(endpoint, Applies::Send, &[given("region", "eu-north-1")])
        else {
            panic!("the stream is required");
        };
        assert!(refused.message.contains("\"stream\""), "{refused}");
    }

    #[test]
    fn what_is_put_to_a_session_is_read_back_in_order_and_the_place_moves_on() {
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let near = node(&format!("http://{address}"), "secret");
        // Two puts, a receive, an empty receive, a put, a receive: an
        // iterator for the first receive, and a read for each.
        let far_end = fixture::serving(near.session(), listener, 7, Session::serve_one);
        near.send("", b"UNA:+.? '").expect("its own stream");
        near.send("orders", &[0, 0xff, b'\r', b'\n'])
            .expect("a stream");
        let arrived = taken(near.receive().expect("received"));
        assert_eq!(arrived.len(), 2);
        assert_eq!(arrived[0].bytes, b"UNA:+.? '");
        assert_eq!(arrived[1].bytes, [0, 0xff, b'\r', b'\n']);
        assert!(
            arrived[0]
                .origin_uri
                .starts_with("aws-kinesis://orders/shardId-000000000000/")
        );
        assert!(near.receive().expect("received").is_empty(), "nothing new");
        near.send("", b"").expect("an empty record");
        let later = taken(near.receive().expect("received"));
        assert_eq!(later.len(), 1, "only what came after");
        assert_eq!(later[0].bytes, [] as [u8; 0]);
        assert_eq!(
            near.position().as_deref(),
            Some(later[0].origin_uri.rsplit('/').next().unwrap_or_default())
        );
        let (session, events) = far_end.join().expect("thread");
        assert_eq!(
            session.records("orders").len(),
            3,
            "a shard is read, not consumed"
        );
        assert_eq!(events[0], Event::Put(arrived[0].clone()));
        assert_matches!(&events[2], Event::Iterated { kind, .. } if kind == "TRIM_HORIZON");
        assert_matches!(events[3], Event::Read { count: 2, .. });
        // The next reads go on with the iterator the last handed back.
        assert_matches!(events[4], Event::Read { count: 0, .. });
        assert_matches!(events[6], Event::Read { count: 1, .. });
        let iterated = |e: &&Event| matches!(e, Event::Iterated { .. });
        assert_eq!(events.iter().filter(iterated).count(), 1);
    }

    #[test]
    fn an_iterator_the_service_no_longer_takes_is_asked_for_again() {
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let near = node(&format!("http://{address}"), "secret");
        // A put, then a receive whose kept iterator is refused, as an
        // expired one is: the refusal, a new iterator and its read.
        let far_end = fixture::serving(near.session(), listener, 4, Session::serve_one);
        near.send("", b"after").expect("put");
        near.reading.keep(Some("orders/expired".to_string()));
        let arrived = taken(near.receive().expect("received"));
        assert_eq!(arrived.len(), 1);
        assert_eq!(arrived[0].bytes, b"after");
        let (_, events) = far_end.join().expect("thread");
        assert_matches!(&events[1], Event::Refused(_), "{events:?}");
        assert_matches!(&events[2], Event::Iterated { kind, .. } if kind == "TRIM_HORIZON");
        assert_matches!(events[3], Event::Read { count: 1, .. });
    }

    /// Every arrival of one receive, accepted in order, as the runtime
    /// accepts a cycle that completed.
    fn taken(arrived: Vec<Arrived>) -> Vec<Taken> {
        arrived
            .into_iter()
            .map(|one| one.taken().expect("accepted"))
            .collect()
    }

    #[test]
    fn a_refused_record_moves_the_place_past_it_and_is_not_read_again() {
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let near = node(&format!("http://{address}"), "secret");
        // Three puts; a read refusing the second; the kept iterator reads
        // nothing.
        let far_end = fixture::serving(near.session(), listener, 6, Session::serve_one);
        for payload in [&b"C1"[..], b"C2", b"C3"] {
            near.send("", payload).expect("put");
        }
        let mut arrived = near.receive().expect("received").into_iter();
        arrived.next().expect("C1").taken().expect("accepted");
        arrived
            .next()
            .expect("C2")
            .refused(transport::Refusal::Unacceptable)
            .expect("refused");
        let third = arrived.next().expect("C3").taken().expect("accepted");
        let place = third.origin_uri.rsplit('/').next().map(str::to_string);
        assert_eq!(near.position(), place, "past C2, at C3");
        assert!(near.receive().expect("received").is_empty(), "C2 not again");
        let (_, events) = far_end.join().expect("thread");
        assert_matches!(events[5], Event::Read { count: 0, .. }, "{events:?}");
    }

    #[test]
    fn a_failed_record_and_what_followed_it_are_read_again_and_nothing_is_skipped() {
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let near = node(&format!("http://{address}"), "secret");
        // Three puts; a read failing the second; a new iterator after the
        // first and its read; then the kept iterator reads nothing.
        let far_end = fixture::serving(near.session(), listener, 8, Session::serve_one);
        for payload in [&b"C1"[..], b"C2", b"C3"] {
            near.send("", payload).expect("put");
        }
        let mut arrived = near.receive().expect("received").into_iter();
        assert!(arrived.as_slice().iter().all(Arrived::defers));
        let source = arrived.as_slice()[1]
            .source_record()
            .expect("stable source");
        let first = arrived.next().expect("C1").taken().expect("accepted");
        arrived.next().expect("C2").failed().expect("failed");
        let third = arrived.next().expect("C3").taken().expect("accepted");
        assert_eq!(
            (first.bytes.as_slice(), third.bytes.as_slice()),
            (&b"C1"[..], &b"C3"[..])
        );
        let place = first.origin_uri.rsplit('/').next().map(str::to_string);
        assert_eq!(near.position(), place, "held at C1");
        let again = near.receive().expect("received again");
        assert_eq!(again[0].source_record(), Some(source));
        let again = taken(again);
        let bytes: Vec<&[u8]> = again.iter().map(|t| t.bytes.as_slice()).collect();
        assert_eq!(bytes, [&b"C2"[..], b"C3"], "C2 and what followed it");
        assert!(near.receive().expect("received").is_empty(), "all accepted");
        let (_, events) = far_end.join().expect("thread");
        let after =
            |e: &Event| matches!(e, Event::Iterated { kind, .. } if kind.starts_with("AFTER"));
        assert!(after(&events[5]), "{events:?}");
        assert_matches!(events[6], Event::Read { count: 2, .. });
        assert_matches!(events[7], Event::Read { count: 0, .. });
    }

    #[test]
    fn a_wrong_secret_is_refused_with_kinesiss_own_status_and_exception() {
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let session = node("http://x", "secret").session();
        let far_end = fixture::serving(session, listener, 1, Session::serve_one);
        let failure = node(&format!("http://{address}"), "wrong")
            .send("", b"x")
            .expect_err("refused");
        assert!(
            failure.message.contains("403 InvalidSignatureException"),
            "{failure}"
        );
        assert!(!failure.retryable);
        let (_, events) = far_end.join().expect("thread");
        assert_eq!(
            events,
            vec![Event::Refused("InvalidSignatureException".to_string())]
        );
    }

    #[test]
    fn a_stream_is_not_claimed_and_an_unreachable_endpoint_is_retryable() {
        let near = node("http://127.0.0.1:1", "secret").on_shard("shardId-000000000001");
        assert!(near.claims().is_none());
        assert_eq!(near.name(), "aws-kinesis");
        assert!(near.directions().receives() && near.directions().sends());
        assert!(near.receive().expect_err("nothing listening").retryable);
        assert_eq!(near.position(), None);
        assert!(
            !node("kinesis.local", "s")
                .send("", b"x")
                .expect_err("no scheme")
                .retryable
        );
    }

    #[test]
    fn what_kinesis_does_not_carry_is_refused_before_the_wire_with_the_reason() {
        let near = node("http://127.0.0.1:1", "secret");
        let over = vec![b'x'; ceiling() + 1];
        let failure = near.send("", &over).expect_err("over the ceiling");
        assert!(!failure.retryable);
        assert!(failure.message.contains("1048576"), "{failure}");
    }

    /// The payloads a record must carry whole: the capability's edge
    /// payloads (`transport::payload`), and one at the brim.
    fn edge_payloads() -> Vec<(&'static str, Vec<u8>)> {
        let mut edges = transport::payload::edge_payloads();
        edges.push(("the brim", vec![b'k'; ceiling()]));
        edges
    }

    #[test]
    fn a_loopback_round_puts_one_record_and_takes_it_at_the_session() {
        let kinesis = KinesisTransport::loopback();
        let arrived = kinesis.round(b"UNA:+.? '").expect("round");
        assert_eq!(arrived.bytes, b"UNA:+.? '");
        assert!(
            arrived
                .origin_uri
                .starts_with("aws-kinesis://orders/shardId-000000000000/"),
            "{}",
            arrived.origin_uri
        );
        assert_eq!(kinesis.name(), "aws-kinesis");
        assert_eq!(kinesis.refuses(&[0, 0xff]), None, "bytes are bytes");
    }

    #[test]
    fn the_loopback_returns_the_edge_payloads_whole_and_refuses_over_the_brim() {
        let kinesis = KinesisTransport::loopback();
        assert_eq!(kinesis.ceiling(), Some(1024 * 1024));
        for (name, payload) in edge_payloads() {
            let arrived = kinesis.round(&payload).expect(name);
            assert_eq!(arrived.bytes, payload, "{name}");
        }
        let over = vec![b'k'; ceiling() + 1];
        let failure = kinesis.round(&over).expect_err("over the brim");
        assert!(failure.message.starts_with("send failed:"), "{failure}");
        assert!(failure.message.contains("1048576"), "{failure}");
    }

    /// A Location puts as its `access_key_id` with the secret access key the
    /// secret it names holds, read at each request (ADR-0015, amendment
    /// 2026-11-25).
    #[test]
    fn a_location_signs_with_the_secret_it_names_as_its_access_key_id() {
        use xcore::settings::given;
        let drawn = Kept::drawn();
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let endpoint = format!("http://{address}");
        let given = [
            given("region", "eu-north-1"),
            given("stream", "orders"),
            given("access_key_id", "AKIDPROBE"),
        ];
        let kept = Arc::new(Kept::default());
        let near = KinesisTransport::open(&endpoint, Applies::Send, &given)
            .expect("built")
            .timing_out_after(Duration::from_secs(2))
            .presenting(kept.presenting_in("partner-x.kinesis", KinesisTransport::OWN))
            .expect("presents its secret");
        let unset = near.send("", b"UNA").expect_err("not set");
        assert!(
            unset.retryable && unset.message.contains("is not set"),
            "{unset}"
        );

        kept.set("partner-x.kinesis", xcore::SecretKind::Password, &drawn);
        let gate = fixture::admitting(aws::signing::OWN[0], "AKIDPROBE", &drawn);
        let far = Session::new("eu-north-1", Some(gate))
            .with_stream("orders")
            .timing_out_after(Some(Duration::from_secs(2)));
        let far_end = fixture::serving(far, listener, 1, Session::serve_one);
        near.send("", b"UNA").expect("signed with the secret");
        let (_, events) = far_end.join().expect("thread");
        assert_matches!(&events[0], Event::Put(taken) if taken.bytes == b"UNA");

        let unnamed = KinesisTransport::open(&endpoint, Applies::Send, &given[..2]).expect("built");
        let Err(refused) = unnamed.presenting(kept.presenting("partner-x.kinesis")) else {
            panic!("no access key ID to sign as");
        };
        assert!(!refused.retryable);
        assert!(refused.message.contains("\"access_key_id\""), "{refused}");
    }
}
