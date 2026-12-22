//! On Linux a program's own `lp_*` would be taken over the ones here (`src/protocol.rs`): the host
//! has them too, with tokens of its own.
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if std::env::var("CARGO_CFG_TARGET_OS").is_ok_and(|os| os == "linux") {
        println!("cargo:rustc-cdylib-link-arg=-Wl,-Bsymbolic");
    }
}
