# Changelog

## [Unreleased]

### Features

- `Acceptor` serves a WireWeaver API over iroh streams, each call with the peer's key (LINK-1).
- `Dialler` connects to an endpoint by its key and gives openers for WireWeaver clients (LINK-2).
- `Link::end` and `Link::end_where` end a guest and its streams at once (LINK-3).
- `Gate` decides who is let in by key and by a first message, and refuses when it fails (GATE-1, GATE-2).
- Every refusal has the same close code, text and earliest time (GATE-3).
- `Bounds` limits connections, unproven connections, streams, message size and idle time, each with a default (LIMIT-1 to LIMIT-6).
- The dialling side builds for `wasm32-unknown-unknown` without default features (WEB-1).
- `Dialler::opener` and `Connected::opener` build for `wasm32-unknown-unknown`, for WireWeaver clients in the browser (WEB-2).
