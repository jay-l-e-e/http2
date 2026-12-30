# Fork of http2 That Behaves as Chrome Does

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)
[![Crates.io](https://img.shields.io/crates/v/http2-vendit.svg)](https://crates.io/crates/http2-vendit)
[![Documentation](https://docs.rs/http2-vendit/badge.svg)][dox]

An HTTP/2 client & server for [Tokio](https://tokio.rs), a fork of [http2](https://github.com/0x676e67/http2), which is a fork of [h2](https://github.com/hyperium/h2).

`http2` orders the pseudo headers and the settings of a connection as a browser does. This fork also encodes the header block itself as Chrome does (which headers enter the dynamic table, how a cookie header is split and which values are compressed) and answers the frames of a server as Chrome does. It is needed until `http2` does both.

More information about this crate can be found in the [crate documentation][dox].

[dox]: https://docs.rs/http2-vendit

## Usage

The library keeps the name `http2`:

```toml
[dependencies]
http2 = { package = "http2-vendit", version = "0.5" }
```
