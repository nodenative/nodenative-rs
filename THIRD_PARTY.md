# Crates that nodenative-rs uses

A program built with nodenative-rs links these crates, from crates.io. Each keeps its own license, all of them
permissive and compatible with the AGPLv3 of nodenative-rs. A binary that contains them carries their copyright
notices: the license files in each crate's source.

The list has the normal dependencies of the workspace's crates, with their default features, on every platform. The
dev-dependencies (benches and tests), the build scripts' and the proc-macros are not in a binary, and not listed.
`scripts/third-party.sh > THIRD_PARTY.md` writes it again from `Cargo.lock`, and CI checks that it is up to date.

| License | Crates |
|---|---|
| (MIT OR Apache-2.0) AND Unicode-3.0 | `unicode-ident` |
| Apache-2.0 / MIT | `fnv` |
| Apache-2.0 AND ISC | `ring` |
| Apache-2.0 OR ISC OR MIT | `rustls`, `rustls-native-certs` |
| Apache-2.0 OR MIT | `atomic-waker`, `bit-set`, `bit-vec`, `concurrent-queue`, `const-oid`, `equivalent`, `fastrand`, `indexmap`, `pin-project-lite`, `polling`, `rustc-hash`, `utf8parse`, `zeroize` |
| Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT | `linux-raw-sys`, `rustix`, `wasi` |
| Apache-2.0/MIT | `bytecount` |
| Apache-2.0 | `unicode-general-category` |
| BSD-2-Clause OR Apache-2.0 OR MIT | `zerocopy` |
| BSD-3-Clause | `subtle` |
| ISC AND (Apache-2.0 OR ISC) AND Apache-2.0 AND MIT AND BSD-3-Clause AND (Apache-2.0 OR ISC OR MIT) AND (Apache-2.0 OR ISC OR MIT-0) | `aws-lc-sys` |
| ISC AND (Apache-2.0 OR ISC) | `aws-lc-rs` |
| ISC | `rustls-webpki`, `untrusted` |
| MIT OR Apache-2.0 OR LGPL-2.1-or-later | `r-efi` |
| MIT OR Apache-2.0 OR Zlib | `lru-slab` |
| MIT OR Apache-2.0 | `ahash`, `allocator-api2`, `anstream`, `anstyle`, `anstyle-parse`, `anstyle-query`, `anstyle-wincon`, `asn1-rs`, `base64`, `bitflags`, `block-buffer`, `cfg-if`, `chacha20`, `clap`, `clap_builder`, `clap_lex`, `colorchoice`, `core-foundation`, `core-foundation-sys`, `cpufeatures`, `crossbeam-utils`, `crypto-common`, `der-parser`, `deranged`, `digest`, `email_address`, `errno`, `futures-channel`, `futures-core`, `futures-io`, `futures-sink`, `futures-task`, `futures-util`, `getrandom`, `hashbrown`, `hermit-abi`, `http`, `httparse`, `httpdate`, `hybrid-array`, `inventory`, `is_terminal_polyfill`, `itoa`, `js-sys`, `lazy_static`, `libc`, `lock_api`, `log`, `memmap2`, `num-bigint`, `num-conv`, `num-integer`, `num-traits`, `oid-registry`, `once_cell`, `once_cell_polyfill`, `openssl-probe`, `parking_lot`, `parking_lot_core`, `percent-encoding`, `powerfmt`, `proc-macro2`, `quinn`, `quinn-proto`, `quinn-udp`, `quote`, `rand`, `rand_core`, `rand_pcg`, `ref-cast`, `regex`, `regex-automata`, `regex-lite`, `regex-syntax`, `rustls-pki-types`, `saphyr-parser`, `scopeguard`, `security-framework`, `security-framework-sys`, `serde`, `serde_core`, `serde_json`, `sha1`, `signal-hook`, `signal-hook-registry`, `smallvec`, `socket2`, `syn`, `thiserror`, `thread_local`, `time`, `time-core`, `tokio-rustls`, `tungstenite`, `typenum`, `wasm-bindgen`, `wasm-bindgen-shared`, `web-time`, `windows-link`, `windows-sys`, `windows-targets`, `windows_aarch64_gnullvm`, `windows_aarch64_msvc`, `windows_i686_gnu`, `windows_i686_gnullvm`, `windows_i686_msvc`, `windows_x86_64_gnu`, `windows_x86_64_gnullvm`, `windows_x86_64_msvc`, `x509-parser` |
| MIT-0 | `borrow-or-share` |
| MIT/Apache-2.0 | `arraydeque`, `minimal-lexical`, `rusticata-macros` |
| MIT | `bytes`, `data-encoding`, `fancy-regex`, `fluent-uri`, `h2`, `h3`, `h3-quinn`, `http-body`, `http-body-util`, `hyper`, `hyper-util`, `jsonc-parser`, `jsonschema`, `jsonschema-graph`, `jsonschema-regex`, `jsonschema-value`, `libduckdb-sys`, `micromap`, `mio`, `nom`, `nu-ansi-term`, `outref`, `redox_syscall`, `referencing`, `schannel`, `sharded-slab`, `slab`, `strsim`, `strum`, `tokio`, `tokio-tungstenite`, `tokio-util`, `tracing`, `tracing-core`, `tracing-log`, `tracing-subscriber`, `try-lock`, `uuid-simd`, `vsimd`, `want`, `zmij` |
| Unlicense OR MIT | `aho-corasick`, `memchr` |
| Zlib OR Apache-2.0 OR MIT | `bytemuck`, `tinyvec` |
| Zlib | `foldhash` |
