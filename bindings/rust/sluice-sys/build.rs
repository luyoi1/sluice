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

fn find_vendored_source_root(manifest_dir: &Path) -> Option<PathBuf> {
    let candidates = [
        manifest_dir.join("vendor").join("sluice"),
        manifest_dir.join("..").join("..").join(".."),
    ];
    candidates.into_iter().find(|cand| {
        cand.join("CMakeLists.txt").is_file()
            && cand.join("src").join("capi").join("sluice_c_api.cc").is_file()
    })
}

fn emit_rerun_if_changed_tree(path: &Path) {
    println!("cargo:rerun-if-changed={}", path.display());
    if path.is_dir() {
        if let Ok(entries) = std::fs::read_dir(path) {
            let mut paths: Vec<PathBuf> = entries.filter_map(|e| e.ok().map(|d| d.path())).collect();
            paths.sort();
            for child in paths {
                emit_rerun_if_changed_tree(&child);
            }
        }
    }
}

fn build_vendored(manifest_dir: &Path) -> PathBuf {
    let src_root = find_vendored_source_root(manifest_dir).unwrap_or_else(|| {
        panic!(
            "sluice-sys `vendored` feature enabled, but Sluice CMake source tree was not found under {}/vendor/sluice or repo root (run `python3 bindings/rust/scripts/stage_vendor.py` before `cargo package`)",
            manifest_dir.display()
        )
    });

    emit_rerun_if_changed_tree(&src_root.join("CMakeLists.txt"));
    emit_rerun_if_changed_tree(&src_root.join("cmake"));
    emit_rerun_if_changed_tree(&src_root.join("modules").join("CMakeLists.txt"));
    emit_rerun_if_changed_tree(&src_root.join("include").join("sluice"));
    emit_rerun_if_changed_tree(&src_root.join("src"));

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let build_dir = out_dir.join("sluice-vendored-build");
    let profile = env::var("PROFILE").unwrap_or_else(|_| "release".to_string());

    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let target_env = env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();
    let target_arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
    let target_features = env::var("CARGO_CFG_TARGET_FEATURE").unwrap_or_default();
    let is_win_msvc = target_os == "windows" && target_env == "msvc";

    // On *-pc-windows-msvc, rustc always links the non-debug CRT (/MD or /MT under +crt-static)
    // even when PROFILE=debug; building CMake in Debug would emit /MDd and _CrtDbgReportW.
    let build_type = if is_win_msvc || profile != "debug" {
        "Release"
    } else {
        "Debug"
    };

    let mut cfg_cmd = Command::new("cmake");
    if env::var_os("CMAKE_GENERATOR").is_none() {
        if target_os == "windows" && target_env == "gnu" {
            cfg_cmd.arg("-G").arg("Ninja");
        } else if is_win_msvc {
            let vs_arch = match target_arch.as_str() {
                "x86_64" => Some("x64"),
                "aarch64" => Some("ARM64"),
                "x86" => Some("Win32"),
                _ => None,
            };
            if let Some(arch) = vs_arch {
                cfg_cmd.arg("-A").arg(arch);
            }
        }
    }
    if is_win_msvc {
        let crt_static = target_features.split(',').any(|f| f.trim() == "crt-static");
        let msvc_rt = if crt_static {
            "MultiThreaded"
        } else {
            "MultiThreadedDLL"
        };
        cfg_cmd.arg(format!("-DCMAKE_MSVC_RUNTIME_LIBRARY={msvc_rt}"));
    }
    cfg_cmd
        .arg("-S")
        .arg(&src_root)
        .arg("-B")
        .arg(&build_dir)
        .arg(format!("-DCMAKE_BUILD_TYPE={build_type}"))
        .arg("-DCMAKE_POSITION_INDEPENDENT_CODE=ON")
        .arg("-DSLUICE_BUILD_SHARED=OFF")
        .arg("-DSLUICE_BUILD_TESTS=OFF")
        .arg("-DSLUICE_BUILD_EXAMPLES=OFF")
        .arg("-DSLUICE_BUILD_BENCHMARKS=OFF")
        .arg("-DSLUICE_INSTALL=OFF");

    let cfg_status = cfg_cmd
        .status()
        .expect("failed to invoke `cmake` for sluice-sys vendored build (is cmake installed on PATH?)");
    assert!(
        cfg_status.success(),
        "cmake configure failed for sluice-sys vendored build (status={cfg_status})"
    );

    let mut build_cmd = Command::new("cmake");
    build_cmd
        .arg("--build")
        .arg(&build_dir)
        .arg("--target")
        .arg("sluice")
        .arg("--config")
        .arg(build_type)
        .arg("--parallel");

    let build_status = build_cmd
        .status()
        .expect("failed to invoke `cmake --build` for sluice-sys vendored build");
    assert!(
        build_status.success(),
        "cmake build failed for sluice-sys vendored build (status={build_status})"
    );

    let multi_cfg_dir = build_dir.join(build_type);
    if multi_cfg_dir.join("sluice.lib").is_file() || multi_cfg_dir.join("libsluice.a").is_file() {
        multi_cfg_dir
    } else {
        build_dir
    }
}

fn main() {
    println!("cargo:rerun-if-env-changed=DOCS_RS");
    println!("cargo:rerun-if-env-changed=SLUICE_LIB_DIR");
    println!("cargo:rerun-if-env-changed=SLUICE_STATIC");
    println!("cargo:rerun-if-env-changed=PKG_CONFIG_PATH");

    // On docs.rs there is no prebuilt libsluice; skip native linking cleanly.
    if env::var_os("DOCS_RS").is_some() {
        return;
    }

    let is_static = env_is_truthy("SLUICE_STATIC");

    // 1. Explicit SLUICE_LIB_DIR (always wins even when --all-features enables `vendored`)
    if let Ok(lib_dir) = env::var("SLUICE_LIB_DIR") {
        let dir = PathBuf::from(lib_dir.trim());
        if !dir.is_dir() {
            panic!("SLUICE_LIB_DIR points to non-existent directory: {}", dir.display());
        }
        emit_link_for_dir(&dir, is_static);
        return;
    }

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));

    // 2. Opt-in `vendored` feature: compile static libsluice from source into OUT_DIR.
    if env::var_os("CARGO_FEATURE_VENDORED").is_some() {
        let lib_dir = build_vendored(&manifest_dir);
        emit_link_for_dir(&lib_dir, true);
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
    let fallback = manifest_dir.join("..").join("..").join("..").join("build");
    if fallback.is_dir() {
        emit_link_for_dir(&fallback, is_static);
        return;
    }

    panic!(
        "Could not locate libsluice: set SLUICE_LIB_DIR, install sluice.pc in PKG_CONFIG_PATH, enable `--features vendored`, or build into {}",
        fallback.display()
    );
}
