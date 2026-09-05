//! Library surface for the router.
//!
//! The transport internals (config parsing, the hand-rolled HTTP/1 framing
//! (`http1`), the splice proxy (`proxy`) and TLS (`tls`)) live here so a single
//! implementation is shared by the `router` binary (`src/main.rs`, a thin entry
//! point over [`proxy::build_state`] + [`proxy::handle_client`]) and by the
//! in-tree tests, including the framing fuzz harness in `tests/`. Exposing them
//! as a library changes no behaviour: the binary calls exactly the same code.

#![forbid(unsafe_code)]

pub mod config;
pub mod http1;
pub mod proxy;
pub mod tls;
