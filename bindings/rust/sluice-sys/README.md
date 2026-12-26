# `sluice-sys`

Zero-dependency raw C99 FFI bindings for the
[Sluice](https://github.com/luyoi1/sluice) concurrency and admission-control
runtime (`SLUICE_1.0`..`1.10`, all 102 versioned `slc_*` C ABI exports).

For safe RAII handles, `!Unpin` futures, and an optional Tokio
`CompletionQueue` driver, use the higher-level `sluice` crate.

## Linking `libsluice`

`build.rs` locates `libsluice` in the following precedence order:

1. `DOCS_RS` set: skips native linking cleanly for documentation builds.
2. `SLUICE_LIB_DIR=/path/to/lib_dir`: links against the given directory
   (set `SLUICE_STATIC=1` to link `libsluice.a` / `sluice.lib` statically).
3. `--features vendored`: builds static `libsluice` from source using `cmake`
   into `OUT_DIR` (uses `vendor/sluice` in packaged crates or the repository
   root in-tree; requires `cmake` and a C++17 compiler on `PATH`).
4. `pkg-config --libs sluice` (respects `PKG_CONFIG_PATH` and `SLUICE_STATIC=1`).
5. In-tree fallback directory `../../../build`.

## Packaging with `vendored`

Before running `cargo package -p sluice-sys` or `cargo publish -p sluice-sys`,
stage the core Sluice C++ sources into `vendor/sluice`:

```bash
python3 bindings/rust/scripts/stage_vendor.py
cargo package -p sluice-sys
python3 bindings/rust/scripts/stage_vendor.py --clean
```

## Requirements & License

- MSRV: Rust `1.77` (`edition = "2021"`).
- Zero Rust runtime or build-script crate dependencies.
- License: MIT (see [LICENSE](LICENSE)).
