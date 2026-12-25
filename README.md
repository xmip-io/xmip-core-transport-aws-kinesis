# xmip-core-transport-aws-kinesis

Amazon Kinesis Data Streams transport, over Kinesis's JSON API signed by Signature Version 4: one record is one Stream, its sequence number kept beside it. A Receive Location reads its shard on from where it last stopped and hands each record on; a Send Location puts a Stream as one record, one mebibyte at most (`ceiling`). A stream and its shard are a Location. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

What AWS (Amazon Web Services) speaks over HTTP, the JSON 1.1 protocol and what Signature Version 4 asks of a request, comes from [xmip-core-transport-aws](https://github.com/xmip-io/xmip-core-transport-aws), where `KINESIS` names this service to it; the endpoint, HTTP itself and the judgment of an answer from [xmip-core-transport-http](https://github.com/xmip-io/xmip-core-transport-http).

## Sending and receiving

A Send Location puts to the stream its `stream` setting names, its address naming only the endpoint (`Configured::own_target` is `transport::destination::OWN`, read through `transport::destination::named`); a target naming another stream still wins (ADR-0064, amendment 2026-11-10). A record goes under the `partition_key`, which decides its shard. A put carries no deduplication key, so a send is at least once. Requests go on connections kept between them (`http::endpoint::Connections`, offering HTTP/1.1).

A Receive Location polls: it reads on with the `NextShardIterator` the last read handed back, and asks `GetShardIterator` for a new one only on its first receive or where the kept one is refused, expired after five minutes unused or its shard gone. The origin URI is `aws-kinesis://stream/shard/sequence`. Nothing is claimed.

## Acknowledgement

A shard is read, never consumed, so what an acknowledgement moves is the transport's own place: the sequence number of the last record the runtime accepted after its whole receive cycle (runtime-model section 5; `reading::Reading`). Each record is handed on whole.

- **Accepted** moves the place to that record, only where it stands at the record before it (`transport::contiguous::Contiguous`); the last record's acceptance keeps the read's `NextShardIterator`.
- **Refused** moves the place the same way: a shard has no place to reject a record into, and the current reader skips a refused record (the runtime audited the refusal).
- **Failed** moves nothing and drops the iterator, so the next receive asks `GetShardIterator` for the records after the place and reads the failed record and every one after it again: at least once, never a skip.

Acceptance and refusal cost no request; a failed cycle costs one `GetShardIterator` on the next receive.

## Security

- **The wire.** Reads and puts alike go over Xmip's TLS (Transport Layer Security), [xmip-core-library-tls](https://github.com/xmip-io/xmip-core-library-tls), wherever the endpoint is `https://`: the http technology's TLS, which its `tls` feature turns on. A stand-in's `http://` endpoint is in the clear.
- **What it presents.** Every read and put carries a Signature Version 4 signature in `Authorization` (`Configured::FRAMES`, `aws::signing::FRAMES`), under the `kinesis` scope (`client::SERVICE`) and the Location's `region`, made by [xmip-core-authenticate-aws-sigv4](https://github.com/xmip-io/xmip-core-authenticate-aws-sigv4). Whose secret signs, and when, is [the AWS crate's](https://github.com/xmip-io/xmip-core-transport-aws#signing) to say.
- **The far end** (`Session`, `KinesisTransport::admitting`) answers a request its admission refuses `403 InvalidSignatureException`.
- **Not spoken yet.** Nothing the service's protocol defines (open problem 278).

## The declaration

`src/declaration.rs` declares the settings and the scheme, `aws-kinesis`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration). `access_key_id` is the AWS crate's, taken by that crate's own `declaration` feature, and `shard` defaults to the crate's `SHARD`, built with the declaration.

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `region` | both | required | the AWS region requests are signed for |
| `access_key_id` | both | optional | the access key ID requests are signed as |
| `stream` | both | required | the data stream read from, and put to by default |
| `shard` | receive | `shardId-000000000000` | the shard read |
| `partition_key` | send | optional | the key a record is put under; one fixed key when left out |
| `timeout` | both | optional | how long an endpoint that stops answering is waited on |

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.

## Recovery

Xmip reads one record at a time for this ordered source. The Ledger commits
the next read position with the Message and its source receipt. A replacement
node restores that position for the same cluster, Receive Port, Location and
broker coordinates. Failed publications leave it unchanged. A refusal advances
only the live reader and can recur after restart until a later publication.
Standalone transport calls keep their own in-memory cursor.
