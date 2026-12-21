use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

fn env_is_truthy(key: &str) -> bool {
    match env::var(key) {
        Ok(val) => {
            let v = val.trim().to_ascii_lowercase();
            matches!(v.as_str(), "1" | "true" | "yes" | "on")
        }
        Err(_) => false,
    }
}

fn try_pkg_config(is_static: bool) -> Option<Vec<String>> {
    let mut cmd = Command::new("pkg-config");
    cmd.arg("--libs");
    if is_static {
        cmd.arg("--static");
    }
    cmd.arg("sluice");
    let out = cmd.output().ok()?;
    if !out.status.success() {
        return None;
    }
    let stdout = String::from_utf8(out.stdout).ok()?;
    let flags: Vec<String> = stdout.split_whitespace().map(|s| s.to_string()).collect();
    if flags.is_empty() {
        None
    } else {
        Some(flags)
    }
}

fn emit_cpp_and_pthread_libs(emit_cpp: bool, emit_pthread: bool) {
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let target_env = env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();
    let target_abi = env::var("CARGO_CFG_TARGET_ABI").unwrap_or_default();
    match target_os.as_str() {
        "linux" | "freebsd" | "netbsd" | "openbsd" | "dragonfly" | "android" => {
            if emit_cpp {
                println!("cargo:rustc-link-lib=dylib=stdc++");
            }
            if emit_pthread {
                println!("cargo:rustc-link-lib=dylib=pthread");
            }
        }
        "macos" | "ios" => {
            if emit_cpp {
                println!("cargo:rustc-link-lib=dylib=c++");
            }
        }
        "windows" if target_env == "gnu" => {
            if emit_cpp {
                if target_abi == "llvm" {
                    println!("cargo:rustc-link-lib=c++");
                } else {
                    println!("cargo:rustc-link-lib=stdc++");
                }
            }
            if emit_pthread {
                println!("cargo:rustc-link-lib=pthread");
            }
        }
        _ => {}
    }
}

fn emit_link_for_dir(dir: &Path, is_static: bool) {
    let dir_str = dir.to_string_lossy();
    println!("cargo:rustc-link-search=native={dir_str}");
    if is_static {
        println!("cargo:rustc-link-lib=static=sluice");
        emit_cpp_and_pthread_libs(true, true);
    } else {
        println!("cargo:rustc-link-lib=dylib=sluice");
        let target_family = env::var("CARGO_CFG_TARGET_FAMILY").unwrap_or_default();
        if target_family == "unix" {
            println!("cargo:rustc-link-arg=-Wl,-rpath,{dir_str}");
            println!("cargo:rpath={dir_str}");
        }
    }
}

fn main() {
    println!("cargo:rerun-if-env-changed=SLUICE_LIB_DIR");
    println!("cargo:rerun-if-env-changed=SLUICE_STATIC");
    println!("cargo:rerun-if-env-changed=PKG_CONFIG_PATH");

    let is_static = env_is_truthy("SLUICE_STATIC");

    // 1. Explicit SLUICE_LIB_DIR
    if let Ok(lib_dir) = env::var("SLUICE_LIB_DIR") {
        let dir = PathBuf::from(lib_dir.trim());
        if !dir.is_dir() {
            panic!("SLUICE_LIB_DIR points to non-existent directory: {}", dir.display());
        }
        emit_link_for_dir(&dir, is_static);
        return;
    }

    // 2. pkg-config --libs sluice
    if let Some(flags) = try_pkg_config(is_static) {
        let mut rpath_dirs: Vec<String> = Vec::new();
        let mut saw_cpp_lib = false;
        let mut saw_pthread = false;
        for flag in flags {
            if let Some(path) = flag.strip_prefix("-L") {
                println!("cargo:rustc-link-search=native={path}");
                if !is_static {
                    rpath_dirs.push(path.to_string());
                }
            } else if let Some(lib) = flag.strip_prefix("-l") {
                if lib == "sluice" && is_static {
                    println!("cargo:rustc-link-lib=static=sluice");
                } else {
                    if matches!(lib, "stdc++" | "c++" | "c++abi") {
                        saw_cpp_lib = true;
                    }
                    if lib == "pthread" {
                        saw_pthread = true;
                    }
                    println!("cargo:rustc-link-lib={lib}");
                }
            } else if flag == "-pthread" {
                saw_pthread = true;
                println!("cargo:rustc-link-lib=dylib=pthread");
            }
        }
        let target_family = env::var("CARGO_CFG_TARGET_FAMILY").unwrap_or_default();
        if !is_static && target_family == "unix" {
            for dir in &rpath_dirs {
                println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
            }
            if !rpath_dirs.is_empty() {
                println!("cargo:rpath={}", rpath_dirs.join(":"));
            }
        }
        if is_static {
            emit_cpp_and_pthread_libs(!saw_cpp_lib, !saw_pthread);
        }
        return;
    }

    // 3. Fallback to ../../../build relative to CARGO_MANIFEST_DIR
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let fallback = manifest_dir.join("..").join("..").join("..").join("build");
    if fallback.is_dir() {
        emit_link_for_dir(&fallback, is_static);
        return;
    }

    panic!(
        "Could not locate libsluice: set SLUICE_LIB_DIR, install sluice.pc in PKG_CONFIG_PATH, or build into {}",
        fallback.display()
    );
}
