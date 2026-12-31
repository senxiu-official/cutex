fn main() {
    // The public command aliases the physical cutex target. The linker
    // directive must continue to apply to that target on both entry paths.
    // Match the native Codex Windows stack reserve. The CLI's typed config and
    // command trees exceed the MSVC default during profile materialization.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows")
        && std::env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc")
    {
        println!("cargo:rustc-link-arg-bin=cutex=/STACK:8388608");
    }
}
