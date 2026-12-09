//! The far end: enough of Kinesis to answer one Location, and what a test
//! or the System Tests put on loopback.
//!
//! Not Kinesis. One session holds the streams it was told of, each one
//! shard of records in memory, admits every request through the admission
//! it is handed — the mechanism's inward side, or the capability's
//! stand-in in a test (ADR-0068) — and answers the three calls with the
//! shapes Kinesis answers them — the shard and sequence number, the
//! iterator, the records with the iterator to continue on, the exception
//! with its type. One handed none takes every request. A sequence number
//! is one counter across the session; an iterator is the stream and an
//! index into it, in the clear, because nothing here needs to hide it.

use std::collections::BTreeMap;
use std::fmt;
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use codec::base64;
use serde_json::{Value, json};
use transport::Taken;
use transport::admit::Admit;
use transport::error::Result;

use crate::KINESIS;
use crate::SHARD;
use crate::client::SERVICE;
use crate::configured::origin;
use aws::json;
use http::server;
use net::http::{Request, Response};

/// What the client did, as [`Session::serve_one`] reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The client put a record; here is the Stream, its origin the stream,
    /// shard and sequence number it landed at.
    Put(Taken),
    /// The client asked for an iterator over `stream` of this kind.
    Iterated { stream: String, kind: String },
    /// The client read `count` records from `stream`.
    Read { stream: String, count: usize },
    /// The client was answered with this exception.
    Refused(String),
}

/// One record held.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    pub sequence_number: String,
    pub partition_key: String,
    pub data: Vec<u8>,
}

/// The far end: one region's streams, each one shard held in memory.
pub struct Session {
    region: String,
    /// What admits each request; none takes every one.
    admit: Option<Arc<dyn Admit>>,
    streams: BTreeMap<String, Vec<Held>>,
    next: u64,
    timeout: Option<Duration>,
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("region", &self.region)
            .field("admitting", &self.admit.is_some())
            .field("streams", &self.streams.len())
            .field("next", &self.next)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl Session {
    /// Answer requests signed in `region`, each admitted through `admit`
    /// where one is handed, every one taken where none is.
    #[must_use]
    pub fn new(region: &str, admit: Option<Arc<dyn Admit>>) -> Self {
        Self {
            region: region.to_string(),
            admit,
            streams: BTreeMap::new(),
            next: 1,
            timeout: None,
        }
    }

    /// Hold a stream called `name`, one shard, empty.
    #[must_use]
    pub fn with_stream(mut self, name: &str) -> Self {
        self.streams.entry(name.to_string()).or_default();
        self
    }

    /// Give up on a client that stops mid-request after `timeout`; wait as
    /// long as the connection does where it is `None`.
    #[must_use]
    pub const fn timing_out_after(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// Every record on `stream`, in order.
    #[must_use]
    pub fn records(&self, stream: &str) -> &[Held] {
        self.streams.get(stream).map_or(&[], Vec::as_slice)
    }

    /// Accept one connection on `listener`, answer its one request, and say
    /// what it was.
    ///
    /// # Errors
    /// Where the connection could not be accepted, broke, or sent nothing.
    pub fn serve_one(&mut self, listener: &TcpListener) -> Result<Event> {
        // A far end holds no Clock: its one request counts on the
        // operating system's.
        let clock = Arc::new(xcore::SystemClock);
        server::serve_one(listener, self.timeout, clock, |request| {
            self.answer(request)
        })
    }

    fn answer(&mut self, request: &Request) -> (Event, Response) {
        let admit = self.admit.as_deref();
        if let Some(failure) = aws::signing::not_admitted(admit, SERVICE, &self.region, request) {
            return refused(403, "InvalidSignatureException", &failure.message);
        }
        let document = match json::document(request) {
            Ok(document) => document,
            Err(failure) => return refused(400, "SerializationException", &failure.message),
        };
        match KINESIS.action(request) {
            Some("PutRecord") => self.put(&document),
            Some("GetShardIterator") => self.iterate(&document),
            Some("GetRecords") => self.read(&document),
            _ => refused(
                400,
                "UnknownOperationException",
                "not one of the three calls",
            ),
        }
    }

    fn put(&mut self, document: &Value) -> (Event, Response) {
        let stream = json::field(document, "StreamName");
        let Ok(data) = base64::decode(json::field(document, "Data")) else {
            return refused(400, "SerializationException", "Data that is not base64");
        };
        let Some(held) = self.streams.get_mut(stream) else {
            return refused(400, "ResourceNotFoundException", "no such stream");
        };
        let Some(following) = self.next.checked_add(1) else {
            return refused(500, "InternalFailure", "every sequence number is spent");
        };
        let sequence_number = format!("{:021}", self.next);
        self.next = following;
        held.push(Held {
            sequence_number: sequence_number.clone(),
            partition_key: json::field(document, "PartitionKey").to_string(),
            data: data.clone(),
        });
        let answer = json!({ "ShardId": SHARD, "SequenceNumber": sequence_number });
        (
            Event::Put(Taken::new(origin(stream, SHARD, &sequence_number), data)),
            json::answer(&answer),
        )
    }

    fn iterate(&self, document: &Value) -> (Event, Response) {
        let stream = json::field(document, "StreamName");
        let kind = json::field(document, "ShardIteratorType");
        let Some(held) = self.streams.get(stream) else {
            return refused(400, "ResourceNotFoundException", "no such stream");
        };
        if json::field(document, "ShardId") != SHARD {
            return refused(400, "ResourceNotFoundException", "no such shard");
        }
        let at = match kind {
            "TRIM_HORIZON" => 0,
            "LATEST" => held.len(),
            "AFTER_SEQUENCE_NUMBER" => {
                let after = json::field(document, "StartingSequenceNumber");
                let found = held.iter().position(|r| r.sequence_number == after);
                match found.and_then(|at| at.checked_add(1)) {
                    Some(at) => at,
                    None => return refused(400, "InvalidArgumentException", "no such sequence"),
                }
            }
            _ => {
                return refused(
                    400,
                    "InvalidArgumentException",
                    "an iterator type not served",
                );
            }
        };
        (
            Event::Iterated {
                stream: stream.to_string(),
                kind: kind.to_string(),
            },
            json::answer(&json!({ "ShardIterator": iterator(stream, at) })),
        )
    }

    fn read(&self, document: &Value) -> (Event, Response) {
        let Some((stream, at)) = json::field(document, "ShardIterator").rsplit_once('/') else {
            return refused(
                400,
                "InvalidArgumentException",
                "an iterator not handed out",
            );
        };
        let (Some(held), Ok(at)) = (self.streams.get(stream), at.parse::<usize>()) else {
            return refused(
                400,
                "InvalidArgumentException",
                "an iterator not handed out",
            );
        };
        let limit = document.get("Limit").and_then(Value::as_u64);
        let Ok(limit) = limit.map_or(Ok(usize::MAX), usize::try_from) else {
            return refused(
                400,
                "InvalidArgumentException",
                "a Limit beyond what is held",
            );
        };
        let taken: Vec<Value> = held
            .iter()
            .skip(at)
            .take(limit)
            .map(|r| {
                json!({
                    "SequenceNumber": r.sequence_number,
                    "PartitionKey": r.partition_key,
                    "Data": base64::encode(&r.data),
                })
            })
            .collect();
        let count = taken.len();
        let answer = json!({
            "Records": taken,
            // Never past the end: a record was taken only where one stood.
            "NextShardIterator": iterator(stream, at.saturating_add(count)),
            "MillisBehindLatest": 0,
        });
        (
            Event::Read {
                stream: stream.to_string(),
                count,
            },
            json::answer(&answer),
        )
    }
}

fn iterator(stream: &str, at: usize) -> String {
    format!("{stream}/{at}")
}

fn refused(status: u16, kind: &str, message: &str) -> (Event, Response) {
    (
        Event::Refused(kind.to_string()),
        json::error(status, kind, message),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws::fixture::signed_by;
    use std::assert_matches;

    fn signed(action: &str, document: &Value) -> Request {
        signed_by(KINESIS.request(action, document), SERVICE, "secret")
    }

    #[test]
    fn a_session_handed_no_admission_takes_every_request() {
        let mut open = Session::new("r", None).with_stream("orders");
        let put = json!({ "StreamName": "orders", "PartitionKey": "k", "Data": "YTxi" });
        let (_, response) = open.answer(&KINESIS.request("PutRecord", &put));
        assert_eq!(response.status, 200);
    }

    #[test]
    fn a_session_answers_in_kinesiss_shapes_and_refuses_a_bad_signature() {
        let gate = http::fixture::admitting(aws::signing::OWN[0], "AKID", "secret");
        let mut session = Session::new("r", Some(gate)).with_stream("orders");
        let put = json!({ "StreamName": "orders", "PartitionKey": "k", "Data": "YTxi" });
        let (event, response) = session.answer(&signed("PutRecord", &put));
        assert_eq!(response.status, 200);
        assert!(
            response
                .text()
                .expect("text")
                .contains("\"ShardId\":\"shardId-000000000000\"")
        );
        let origin = "aws-kinesis://orders/shardId-000000000000/000000000000000000001";
        assert_eq!(event, Event::Put(Taken::new(origin, b"a<b".to_vec())));
        let iterate = json!({
            "StreamName": "orders", "ShardId": SHARD, "ShardIteratorType": "TRIM_HORIZON"
        });
        let (_, response) = session.answer(&signed("GetShardIterator", &iterate));
        assert!(
            response
                .text()
                .expect("text")
                .contains("\"ShardIterator\":\"orders/0\"")
        );
        let read = json!({ "ShardIterator": "orders/0", "Limit": 10 });
        let (event, response) = session.answer(&signed("GetRecords", &read));
        assert!(response.text().expect("text").contains("\"Data\":\"YTxi\""));
        assert!(
            response
                .text()
                .expect("text")
                .contains("\"NextShardIterator\":\"orders/1\"")
        );
        assert_matches!(event, Event::Read { count: 1, .. });
        let read = json!({ "ShardIterator": "orders/1" });
        let (event, _) = session.answer(&signed("GetRecords", &read));
        assert_matches!(event, Event::Read { count: 0, .. });
        let read = json!({ "ShardIterator": "invoices/0" });
        let (event, _) = session.answer(&signed("GetRecords", &read));
        assert_eq!(
            event,
            Event::Refused("InvalidArgumentException".to_string())
        );
        let latest = json!({
            "StreamName": "orders", "ShardId": SHARD, "ShardIteratorType": "LATEST"
        });
        let (_, response) = session.answer(&signed("GetShardIterator", &latest));
        assert!(response.text().expect("text").contains("\"orders/1\""));
        let (_, response) = session.answer(&signed("ListStreams", &json!({})));
        assert_eq!(response.status, 400);
        let other = signed_by(KINESIS.request("PutRecord", &put), SERVICE, "wrong");
        let (event, response) = session.answer(&other);
        assert_eq!(
            event,
            Event::Refused("InvalidSignatureException".to_string())
        );
        assert_eq!(response.status, 403);
        assert_eq!(session.records("orders").len(), 1);
        assert_eq!(session.records("invoices"), []);
    }
}
