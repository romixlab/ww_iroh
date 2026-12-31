# ww_iroh features

This file is the single source of truth for what `ww_iroh` supports and what is planned.

- **Status**: ✅ done, 🚧 in progress (the note says what is missing), 📋 planned, 💡 idea, ⛔ blocked (the note says on what).
- **IDs** (`GATE-2`) are stable: never renumber or reuse one. A new item takes the next free number of its area.
- A finished item gets its status in the change that finishes it, with a pointer to its test.

## The link (`LINK`)

- ✅ **LINK-1 Accepting side**: `Acceptor` takes the connections of one protocol name (ALPN) and hands each stream to a WireWeaver listener with the peer's key as `Peer::Key`. Test: `link::two_endpoints_call_each_other`.
- ✅ **LINK-2 Dialling side**: `Dialler::opener` gives a connection to each stream, `Connected::opener` puts many streams on one. Test: `link::clients_share_a_connection_until_the_last_one_is_dropped`.
- ✅ **LINK-3 Ending a guest**: `Link::end` and `Link::end_where` close the connections of a key at once, unproven ones too. Test: `link::an_ended_guest_loses_its_streams_and_the_others_stay`.
- 💡 **LINK-4 Several protocols on one endpoint**: today the link takes every connection of its endpoint and refuses other protocols.

## The gate (`GATE`)

- ✅ **GATE-1 By key and by first message**: the program's `Gate` is asked about the key, then, where it wants to, about a first message. Nothing of the API is reachable before its yes. Tests: `gate::a_secret_lets_in`, `gate::no_stream_opens_before_the_yes`.
- ✅ **GATE-2 Refuses when in doubt**: an error, a panic, no answer in time and a late, malformed or too long message all refuse. Tests: the module `gate`.
- ✅ **GATE-3 One refusal**: every refusal has one close code and one text, and is held back until the same time. Test: `gate::every_refusal_looks_the_same_and_takes_the_same_time`.

## Bounds (`LIMIT`)

Each is a field of `Bounds` with a named default, and has a test in the module `bounds`.

- ✅ **LIMIT-1 Connections**: at once, and of one key.
- ✅ **LIMIT-2 Unproven connections**: at once, from one sender, and how long. Half of the places are kept from forged addresses.
- ✅ **LIMIT-3 Streams**: open in one connection, and of one key while they wait for their opening.
- ✅ **LIMIT-4 Message size**: of the first message, and of each message of the API.
- ✅ **LIMIT-5 Idle time**: without a packet, and without an open stream.
- ✅ **LIMIT-6 New bounds while the link runs**: `Link::set_bounds`, all but the message size.
- 💡 **LIMIT-7 Bytes per second of one peer**: a guest can use all of the uplink today.

## The browser (`WEB`)

- ✅ **WEB-1 The dialling side builds for `wasm32-unknown-unknown`**: with `default-features = false`. CI job `just wasm`.
- ⛔ **WEB-2 Openers for WireWeaver clients in the browser**: `Dialler::opener` and `Connected::opener` are left out there, `Connected::stream` is not. Blocked on `wire_weaver_client`, whose feature `byte_stream` has to build for wasm.
- 📋 **WEB-3 A test in a real browser**: a page dials an endpoint through a relay on the same host.
