The sources come from [vte 0.15.0](https://crates.io/crates/vte/0.15.0)
at upstream commit `3b3da71c34cc1256c7e20981cf03f8eb95e08ffc`. The SHA-256
of the published crate is `a5924018406ce0063cd67f8e008104968b74b563ee1b85dde3ed1f7cb87d3dbd`.
The manifest is `Cargo.toml.orig` from that archive.

Zed keeps an ANSI processor for each command output in an agent thread.
An eager 2 MiB synchronized update buffer per processor consumes a large
part of the Windows commit limit when long threads reopen. The patch in
`src/ansi.rs` starts this buffer empty and rounds growth to powers of two
within the existing limit. It preserves mode transitions and buffer reuse.
Two regression tests cover ordinary output, a split escape, synchronized
updates and uneven chunks near the limit. The workspace patch keeps the
terminal and Alacritty on the same types. Remove the patch, workspace
exclusion and this directory once the registry release includes the fix.
