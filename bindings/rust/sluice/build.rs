fn main() {
    println!("cargo:rustc-check-cfg=cfg(docsrs)");
    let target_family = std::env::var("CARGO_CFG_TARGET_FAMILY").unwrap_or_default();
    if target_family == "unix" {
        if let Ok(rpath) = std::env::var("DEP_SLUICE_RPATH") {
            for dir in rpath.split(':').filter(|s| !s.is_empty()) {
                println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
            }
        }
    }
}
