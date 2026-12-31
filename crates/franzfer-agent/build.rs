fn main() {
    // The nested AWS SDK futures and Tokio entry point can overflow the
    // default MSVC executable stack in a debug build. Reserve, do not commit,
    // the same 8 MiB as the dedicated Windows service worker.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows")
        && std::env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc")
    {
        println!("cargo:rustc-link-arg-bin=franzfer=/STACK:8388608");
    }
}
