//! Lets the extension link on macOS. A PHP extension calls into PHP, and
//! those symbols are resolved only when PHP loads it, so the macOS linker
//! must accept them as undefined (ADR 0035). Linux linkers already allow
//! that for a shared library. A build script reaches every target of
//! this package, the unit tests included, from whatever directory cargo
//! runs in, which a `.cargo/config.toml` would not.
fn main() {
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rustc-link-arg=-undefined");
        println!("cargo:rustc-link-arg=dynamic_lookup");
    }
}
