//! Xmip's side: the three calls a Location makes, each one signed JSON
//! request over one connection to the Kinesis endpoint.
//!
//! The endpoint is the service — `https://kinesis.eu-north-1.amazonaws.com`
//! at AWS, `http://127.0.0.1:4566` for a stand-in — and every
//! request is a `POST` to `/` naming its action. A stream is read a shard
//! at a time through an iterator: ask for one at a position, take records
//! with it, continue with the one the answer hands back.

use std::fmt;
use std::time::Duration;

use codec::base64;
use serde_json::{Value, json};
use transport::Presenting;
use transport::error::{Result, protocol_error};

use crate::KINESIS;
use aws::signing::Signer;
use http::endpoint::{Connections, Offer};
use net::Endpoint;

/// The service both ends sign and admit a request for, the scope's second
/// half beside the region.
pub const SERVICE: &str = "kinesis";

/// The most one `GetRecords` hands back.
pub const MAX_RECORDS: u16 = 10_000;

/// One record as it came off a shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub sequence_number: String,
    pub partition_key: String,
    pub data: Vec<u8>,
}

/// Where a shard is read from, in Kinesis's own words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position<'a> {
    /// The oldest record still held: `TRIM_HORIZON`.
    Oldest,
    /// The record after this sequence number: `AFTER_SEQUENCE_NUMBER`.
    After(&'a str),
    /// Only what arrives from now on: `LATEST`.
    Latest,
}

impl Position<'_> {
    /// The `ShardIteratorType` this position asks for.
    #[must_use]
    pub const fn kind(self) -> &'static str {
        match self {
            Self::Oldest => "TRIM_HORIZON",
            Self::After(_) => "AFTER_SEQUENCE_NUMBER",
            Self::Latest => "LATEST",
        }
    }
}

/// One Kinesis endpoint as a Location speaks to it, each request signed.
pub struct Client {
    endpoint: Endpoint,
    signer: Signer,
    timeout: Option<Duration>,
    /// The connections kept to the service, shared with the transport
    /// that made this client.
    connections: Connections,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("endpoint", &self.endpoint)
            .field("signer", &self.signer)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Speak to the Kinesis endpoint at `endpoint` — `http://host:port` or
    /// `https://host:port` — in `region`, each request signed by the
    /// identity `presenting` holds, for `access_key` where it is the
    /// Location's own secret; unsigned where none is handed.
    ///
    /// # Errors
    /// Where `endpoint` is not an HTTP URL.
    pub fn new(
        endpoint: &str,
        region: &str,
        access_key: &str,
        presenting: Option<Presenting>,
    ) -> Result<Self> {
        let endpoint = Endpoint::parse(endpoint)?;
        let signer = http::signed::Signer::new(presenting, access_key, &endpoint, "aws-kinesis");
        Ok(Self {
            endpoint,
            signer: Signer::new(SERVICE, region, signer),
            timeout: None,
            connections: Connections::new(),
        })
    }

    /// Give up on an endpoint that stops answering after `timeout`.
    #[must_use]
    pub const fn timing_out_after(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Keep connections among `connections`, which the transport holds
    /// across every client it makes.
    #[must_use]
    pub fn sharing(mut self, connections: Connections) -> Self {
        self.connections = connections;
        self
    }

    /// Put `bytes` as one record on `stream` under `partition_key`, and
    /// learn the shard and the sequence number it landed at.
    ///
    /// # Errors
    /// Where the endpoint refused or could not be reached.
    pub fn put_record(
        &self,
        stream: &str,
        partition_key: &str,
        bytes: &[u8],
    ) -> Result<(String, String)> {
        let document = json!({
            "StreamName": stream,
            "PartitionKey": partition_key,
            "Data": base64::encode(bytes),
        });
        let answer = self.call("PutRecord", &document)?;
        Ok((text(&answer, "ShardId"), text(&answer, "SequenceNumber")))
    }

    /// An iterator over `shard` of `stream`, from `position`.
    ///
    /// # Errors
    /// Where there is no such stream or shard, or the endpoint refused or
    /// could not be reached.
    pub fn shard_iterator(
        &self,
        stream: &str,
        shard: &str,
        position: Position<'_>,
    ) -> Result<String> {
        let mut document = json!({
            "StreamName": stream,
            "ShardId": shard,
            "ShardIteratorType": position.kind(),
        });
        if let Position::After(sequence_number) = position {
            document["StartingSequenceNumber"] = sequence_number.into();
        }
        Ok(text(
            &self.call("GetShardIterator", &document)?,
            "ShardIterator",
        ))
    }

    /// Up to `limit` records from `iterator`, and the iterator to continue
    /// with — `None` where the shard is closed. Named for Kinesis's own
    /// action, `GetRecords`, not a getter.
    ///
    /// # Errors
    /// Where the iterator is spent, or the endpoint refused, could not be
    /// reached, or answered with records that are not base64.
    pub fn get_records(&self, iterator: &str, limit: u16) -> Result<(Vec<Record>, Option<String>)> {
        let document = json!({ "ShardIterator": iterator, "Limit": limit });
        let answer = self.call("GetRecords", &document)?;
        let records = answer["Records"]
            .as_array()
            .map(|records| records.iter().map(record).collect::<Result<Vec<_>>>())
            .transpose()?
            .unwrap_or_default();
        let next = answer["NextShardIterator"].as_str().map(str::to_string);
        Ok((records, next))
    }

    fn call(&self, action: &str, document: &Value) -> Result<Value> {
        let request = KINESIS
            .request(action, document)
            .header("Host", &self.endpoint.authority());
        let signed = self.signer.sign(request)?;
        let answer =
            self.connections
                .exchange(&self.endpoint, self.timeout, Offer::Http11, &signed)?;
        KINESIS.judge(answer)
    }
}

fn text(document: &Value, name: &str) -> String {
    document[name].as_str().unwrap_or_default().to_string()
}

fn record(value: &Value) -> Result<Record> {
    let data = base64::decode(value["Data"].as_str().unwrap_or_default())
        .map_err(|e| protocol_error(format!("a record whose Data is not base64: {e}")))?;
    Ok(Record {
        sequence_number: text(value, "SequenceNumber"),
        partition_key: text(value, "PartitionKey"),
        data,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::{Event, Session};
    use std::assert_matches;
    use std::sync::Arc;
    use transport::secured::Kept;
    use transport::socket;
    use xcore::SecretKind;

    /// Both ends sign and admit by the capability's stand-in (ADR-0068).
    #[test]
    fn the_three_calls_reach_a_session_and_come_back_shaped_as_kinesis_shapes_them() {
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let (kept, secret) = (Arc::new(Kept::default()), Kept::drawn());
        kept.set("partner-x.kinesis", SecretKind::Password, &secret);
        let gate = http::fixture::admitting(aws::signing::OWN[0], "AKID", &secret);
        let far_end = std::thread::spawn(move || {
            let mut session = Session::new("eu-north-1", Some(gate))
                .with_stream("orders")
                .timing_out_after(Duration::from_secs(2));
            let events: Vec<Event> = (0..7)
                .map(|_| session.serve_one(&listener).expect("served"))
                .collect();
            (session, events)
        });
        let presenting = kept.presenting_in("partner-x.kinesis", aws::signing::OWN);
        let endpoint = format!("http://{address}");
        let client = Client::new(&endpoint, "eu-north-1", "AKID", Some(presenting))
            .expect("endpoint")
            .timing_out_after(Duration::from_secs(2));
        let (shard, first) = client
            .put_record("orders", "k1", b"UNA:+.? '")
            .expect("put");
        assert_eq!(shard, crate::SHARD);
        client
            .put_record("orders", "k2", &[0, 0xff, b'\n'])
            .expect("put");
        let iterator = client
            .shard_iterator("orders", &shard, Position::Oldest)
            .expect("iterator");
        let (records, next) = client.get_records(&iterator, 10).expect("records");
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].sequence_number, first);
        assert_eq!(records[0].partition_key, "k1");
        assert_eq!(records[0].data, b"UNA:+.? '");
        assert_eq!(records[1].data, [0, 0xff, b'\n']);
        let iterator = client
            .shard_iterator("orders", &shard, Position::After(&first))
            .expect("iterator");
        let (records, _) = client.get_records(&iterator, 10).expect("records");
        assert_eq!(records.len(), 1, "after the first");
        assert!(next.is_some(), "the shard stays open");
        let missing = client
            .shard_iterator("invoices", &shard, Position::Oldest)
            .expect_err("no such stream");
        assert!(
            missing.message.contains("400 ResourceNotFoundException"),
            "{missing}"
        );
        assert!(!missing.retryable);
        let (session, events) = far_end.join().expect("thread");
        assert_eq!(session.records("orders").len(), 2);
        assert_matches!(&events[2], Event::Iterated { kind, .. } if kind == "TRIM_HORIZON");
        assert_matches!(&events[3], Event::Read { count: 2, .. });
        assert_eq!(
            events[6],
            Event::Refused("ResourceNotFoundException".to_string())
        );
    }

    #[test]
    fn what_is_not_an_endpoint_is_refused_and_nobody_listening_is_retryable() {
        assert!(Client::new("kinesis.local", "r", "a", None).is_err());
        let client = Client::new("http://127.0.0.1:1", "r", "a", None).expect("endpoint");
        assert!(
            client
                .put_record("s", "k", b"x")
                .expect_err("nobody")
                .retryable
        );
        assert_eq!(Position::Latest.kind(), "LATEST");
        assert!(record(&json!({ "Data": "not base64!" })).is_err());
    }
}
