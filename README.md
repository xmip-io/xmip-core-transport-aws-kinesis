# xmip-core-transport-aws-kinesis

Amazon Kinesis Data Streams transport: Signature Version 4 over the JSON API — put a Stream as one record, read a shard on from where it last stopped — a stream and its shard are a Location. A technology of [xmip-core-transport](https://github.com/IlleNilsson/xmip-core-transport).

A Send Location puts to the stream its `stream` setting names: it sends to the empty target (`Configured::own_target`, `transport::destination::OWN`), which it reads, through `transport::destination::named`, as that stream, its address naming only the endpoint. A target naming another stream still wins (ADR-0064, amendment 2026-11-10). What a Location is configured with is declared in `declaration.rs` and read through it in `configured.rs`.

Nothing here computes a signature (ADR-0068, amendment 2026-12-04; the owner, 2026-12-04: *Each authentication should be in its module aka repo*):

- **A Location** signs each request by the presenter of the identity it is handed — [xmip-core-authenticate-aws-sigv4](https://github.com/IlleNilsson/xmip-core-authenticate-aws-sigv4)'s, handed in by the build — through `http::signed`, under the `kinesis` scope (`client::SERVICE`). It presents in `Authorization` (`Configured::FRAMES`), its own secret as a secret access key (`Configured::OWN`). A Location handed no identity sends unsigned, as an anonymous client does.
- **The far end** (`Session`, `KinesisTransport::admitting`) hands each request to the admission it is handed — the mechanism's inward side behind the gates, built where it is linked — and answers a refusal `403 InvalidSignatureException` in the mechanism's words. One handed none takes every request, as an open stream does.
- **This crate's tests** sign and admit by the transport capability's stand-in (`http::fixture::admitting`); Signature Version 4 is tested in its module.

Until 2026-12-04 the signer was `aws::sigv4`, both sides. What AWS speaks over HTTP beside it, the JSON 1.1 protocol among it, comes from [xmip-core-transport-aws](https://github.com/IlleNilsson/xmip-core-transport-aws), where every AWS technology shares it (ADR-0044, amendment 2026-09-24); HTTP itself comes from [xmip-core-transport-http](https://github.com/IlleNilsson/xmip-core-transport-http).

A Location signs as the access key ID its `access_key_id` setting names, with the secret access key its `secret` holds: a `password` secret kept in the Administration Database and never in configuration, read at each request, so one set or replaced reaches the next request without a restart (ADR-0019, amendment 2026-10-29; ADR-0015, amendment 2026-11-25). A Location naming a secret and no `access_key_id` is refused as the node starts: Signature Version 4 names the access key ID with every signature (`aws::access_key`).

A Receive Location reads on with the `NextShardIterator` the last read handed back, and asks `GetShardIterator` for a new one only on its first receive or where the kept one is refused — expired after five minutes unused, or its shard gone. Until 2026-09-28 every receive asked for a new iterator.

## How a received record is acknowledged

A shard is read, never consumed, so what an acknowledgement moves is the transport's own place: the sequence number of the last record the runtime accepted after its whole receive cycle (runtime-model section 5). Each record is handed on whole. Accepted moves the place to that record only where it stands at the record before it (`transport::contiguous::Contiguous`), and the last record's acceptance keeps the read's `NextShardIterator`; Refused moves the place the same way: a shard has no place to reject a record into, and a refused record is not read again (the runtime audited the refusal). Failed moves nothing and drops the iterator, so the next receive asks `GetShardIterator` for the records after the place and reads the failed record and every one after it again — at-least-once, never a skip. Acceptance and refusal cost no request; a failed cycle costs one `GetShardIterator` on the next receive.

Requests go on connections kept between them (`http::endpoint::Connections`, offering HTTP/1.1): the transport holds them and hands them to every client it makes, so a call costs one exchange and not a connect, a TLS handshake and a `Connection: close`, as it did until 2026-09-27.

## The declaration

What a Location of this technology is configured with is two `const`s in its `declaration` module, `src/declaration.rs`, beside the code, which `Configured` reads (ADR-0064, amendment 2026-11-26): `declaration::SETTINGS`, `region`, `access_key_id`, `stream`, `shard`, `partition_key` and `timeout`, and `SCHEMES`, `aws-kinesis`; `access_key_id` is the AWS crate's, which this crate's declaration takes by that crate's own `declaration` feature, and `shard` defaults to the crate's `SHARD`, built with the declaration. Built with its `declaration` feature alone (`--no-default-features --features declaration`), the crate is those and nothing more: its code and every crate the code is built on — the http technology, and with it TLS — are behind the default feature, and `tls`, which is code, turns the default on with it. So the library the surfaces load carries it without the code, through the gathering crate xmip-core-declaration (open problem 48), and the language server and the desktop suggest and check a Kinesis Location's settings, its `access_key_id` among them, though no node in their process loaded the technology. `test/Declaration.Test.ps1` in the estate holds that the declaration builds nothing the transport capability does not.

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`IlleNilsson/.github@v1`.
