fn main() {
    if let Ok(rpath) = std::env::var("DEP_SLUICE_RPATH") {
        for dir in rpath.split(':').filter(|s| !s.is_empty()) {
            println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
        }
    }
}
