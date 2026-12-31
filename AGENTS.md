# ww_iroh

WireWeaver APIs over iroh: a thin adapter that puts a gate and bounds between iroh's connections and
`wire_weaver_server`, and dials for `wire_weaver_client`. This is a public repository: neutral text everywhere, no
names, no other private project.

## Files

- `crates/ww_iroh`: the library. Its crate docs state the trust model and what a flood of connections can still do.
  Keep them true with every change here.
  - `accept.rs`: `Acceptor`, `Link` and a connection from its first packet to its end.
  - `places.rs`: the one table of connections: counting against the bounds, and ending by key.
  - `gate.rs`, `bounds.rs`, `clock.rs`, `close.rs`: the `Gate` trait, the limits, injected time, the close codes.
  - `dial.rs`, `stream.rs`: the dialling side. They build for `wasm32-unknown-unknown`.
  - `tests/it`: one test binary; `kit.rs` has the loopback endpoints, the clock and the gate of the tests.
- `examples/greeter_api`, `examples/greeter`: the API of the example, its service and its client. They know nothing of
  `ww_iroh`, so that the library can use them in its tests.
- `layers.toml`: the crate map. `FEATURES.md`: the only status tracker. `CHANGELOG.md`: one line per change.

## Commands

- `just test`, `just lint`, `just wasm`, `just fmt`. `just jobs=N RECIPE` limits the parallel jobs.
- `just wasm` needs clang, because ring compiles C for wasm.

## Rules of the code

- **Deny by default.** An unproven connection has no credit for a stream; the credit is given in one place,
  `Accepted::serve`, after the gate's yes. Every way out of `Accepted::prove` other than `Ok` refuses.
- **One refusal.** A new reason to refuse is a variant of `Refused` for the program's log. The peer always gets
  `close::REFUSED`, no sooner than `refusal_wait`.
- **The table before the question.** A connection is in `Places` with its key before the gate is asked. This makes
  `end_where` after a change of the gate complete. Do not reorder it.
- **Every limit is a field of `Bounds`** with a default in `bounds::defaults` and a test that reaches it.
- **No lock across an await,** and no call of the program's code (`Gate`, the closure of `end_where`) under a lock.
- **Facts about iroh come from its source** at the version in `Cargo.lock`, not from memory.

## Tests

- Real endpoints on loopback sockets: no relay, no address lookup, no network outside the host.
- No sleep decides an outcome. The test moves `ManualClock` and waits for a state with `until`. Tokio's paused clock
  does not work with real sockets. QUIC keeps real time; `bounds::the_time_without_a_packet` waits for it.
- To show that something is refused in time, wait until the link waits on the clock, then move the clock.

## Dependencies

- Everything comes with `default-features = false`. WireWeaver and exact_units come by git without a pin;
  `Cargo.lock` holds the commit, and `cargo update -p NAME` moves it.
- iroh is the only crate of its makers that is used directly. Of its default features only `tls-ring` is on: no port
  mapping, no metrics, no post-quantum key exchange.
- Native code, from `cargo tree -e normal,build`:
  - `ring` compiles C and assembly with `cc`. rustls needs a crypto provider, and ring is the one iroh offers that
    also builds for wasm.
  - `blake3` compiles C and assembly with `cc`, taken by iroh's dependencies. No feature of iroh leaves it out.
  - `netlink-sys` (Linux) has no C: it declares the system calls that tell iroh of network changes.

## Commits

`type(scope): change` in the imperative, at most 72 characters, a feature ID last in parentheses. The body has at most
5 lines and says how the change was tested. A change brings its test, its `CHANGELOG.md` line and its status in
`FEATURES.md`.
