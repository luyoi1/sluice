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
            let is_musl = target_os == "linux" && target_env == "musl";
            if emit_cpp {
                if is_musl {
                    println!("cargo:rustc-link-lib=stdc++");
                } else {
                    println!("cargo:rustc-link-lib=dylib=stdc++");
                }
            }
            if emit_pthread {
                if is_musl {
                    println!("cargo:rustc-link-lib=pthread");
                } else {
                    println!("cargo:rustc-link-lib=dylib=pthread");
                }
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

fn env_var_non_empty(key: &str) -> Option<String> {
    println!("cargo:rerun-if-env-changed={key}");
    env::var(key).ok().and_then(|v| {
        let trimmed = v.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

fn target_prefixed_env(base: &str, target: &str, is_cross: bool) -> Option<String> {
    if !target.is_empty() {
        let target_under = target.replace('-', "_");
        if let Some(val) = env_var_non_empty(&format!("{base}_{target_under}")) {
            return Some(val);
        }
        if let Some(val) = env_var_non_empty(&format!("{base}_{target}")) {
            return Some(val);
        }
    }
    if is_cross {
        if let Some(val) = env_var_non_empty(&format!("TARGET_{base}")) {
            return Some(val);
        }
    }
    None
}

fn find_executable_on_path(bin: &str) -> Option<String> {
    let path_var = env::var_os("PATH")?;
    for dir in env::split_paths(&path_var) {
        if dir.join(bin).is_file() {
            return Some(bin.to_string());
        }
        #[cfg(windows)]
        {
            let exe = format!("{bin}.exe");
            if dir.join(&exe).is_file() {
                return Some(exe);
            }
        }
    }
    None
}

fn default_linux_cross_compiler(target_arch: &str, target_env: &str, cxx: bool) -> Option<String> {
    let tool = if cxx { "g++" } else { "gcc" };
    let candidates: Vec<String> = match target_env {
        "musl" => vec![
            format!("{target_arch}-linux-musl-{tool}"),
            format!("{target_arch}-alpine-linux-musl-{tool}"),
        ],
        "gnu" => vec![format!("{target_arch}-linux-gnu-{tool}")],
        _ => Vec::new(),
    };
    candidates
        .into_iter()
        .find_map(|cand| find_executable_on_path(&cand))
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

    let host = env::var("HOST").unwrap_or_default();
    let target = env::var("TARGET").unwrap_or_default();
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let target_env = env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();
    let target_arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
    let target_features = env::var("CARGO_CFG_TARGET_FEATURE").unwrap_or_default();
    let is_cross = !host.is_empty() && !target.is_empty() && host != target;
    let is_win_msvc = target_os == "windows" && target_env == "msvc";

    // On *-pc-windows-msvc, rustc always links the non-debug CRT (/MD or /MT under +crt-static)
    // even when PROFILE=debug; building CMake in Debug would emit /MDd and _CrtDbgReportW.
    let build_type = if is_win_msvc || profile != "debug" {
        "Release"
    } else {
        "Debug"
    };

    let mut cfg_cmd = Command::new("cmake");
    println!("cargo:rerun-if-env-changed=CMAKE_GENERATOR");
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

    let toolchain_file = target_prefixed_env("CMAKE_TOOLCHAIN_FILE", &target, is_cross)
        .or_else(|| env_var_non_empty("CMAKE_TOOLCHAIN_FILE"));
    let has_toolchain_file = toolchain_file.is_some();
    if let Some(tc) = toolchain_file {
        cfg_cmd.arg(format!("-DCMAKE_TOOLCHAIN_FILE={tc}"));
    }

    if let Some(sysroot) = target_prefixed_env("CMAKE_SYSROOT", &target, is_cross)
        .or_else(|| env_var_non_empty("CMAKE_SYSROOT"))
    {
        cfg_cmd.arg(format!("-DCMAKE_SYSROOT={sysroot}"));
    }

    if let Some(osx_arch) = env_var_non_empty("CMAKE_OSX_ARCHITECTURES") {
        cfg_cmd.arg(format!("-DCMAKE_OSX_ARCHITECTURES={osx_arch}"));
    } else if is_cross && matches!(target_os.as_str(), "macos" | "ios") {
        let osx_arch = match target_arch.as_str() {
            "aarch64" => Some("arm64"),
            "x86_64" => Some("x86_64"),
            _ => None,
        };
        if let Some(arch) = osx_arch {
            cfg_cmd.arg(format!("-DCMAKE_OSX_ARCHITECTURES={arch}"));
        }
    }

    if let Some(sys_name) = env_var_non_empty("CMAKE_SYSTEM_NAME") {
        cfg_cmd.arg(format!("-DCMAKE_SYSTEM_NAME={sys_name}"));
    } else if is_cross && !has_toolchain_file {
        let sys_name = match target_os.as_str() {
            "linux" => Some("Linux"),
            "macos" => Some("Darwin"),
            "ios" => Some("iOS"),
            "windows" => Some("Windows"),
            "freebsd" => Some("FreeBSD"),
            "netbsd" => Some("NetBSD"),
            "openbsd" => Some("OpenBSD"),
            "dragonfly" => Some("DragonFly"),
            "android" => Some("Android"),
            _ => None,
        };
        if let Some(name) = sys_name {
            cfg_cmd.arg(format!("-DCMAKE_SYSTEM_NAME={name}"));
        }
    }

    if let Some(sys_proc) = env_var_non_empty("CMAKE_SYSTEM_PROCESSOR") {
        cfg_cmd.arg(format!("-DCMAKE_SYSTEM_PROCESSOR={sys_proc}"));
    } else if is_cross && !has_toolchain_file && !target_arch.is_empty() {
        let sys_proc = match (target_os.as_str(), target_arch.as_str()) {
            ("macos" | "ios", "aarch64") => "arm64",
            (_, "x86") => "i686",
            (_, arch) => arch,
        };
        cfg_cmd.arg(format!("-DCMAKE_SYSTEM_PROCESSOR={sys_proc}"));
    }

    let c_compiler = env_var_non_empty("CMAKE_C_COMPILER")
        .or_else(|| target_prefixed_env("CC", &target, is_cross))
        .or_else(|| {
            if is_cross && !has_toolchain_file && target_os == "linux" {
                default_linux_cross_compiler(&target_arch, &target_env, false)
            } else {
                None
            }
        });
    if let Some(cc) = c_compiler {
        cfg_cmd.arg(format!("-DCMAKE_C_COMPILER={cc}"));
    }

    let cxx_compiler = env_var_non_empty("CMAKE_CXX_COMPILER")
        .or_else(|| target_prefixed_env("CXX", &target, is_cross))
        .or_else(|| {
            if is_cross && !has_toolchain_file && target_os == "linux" {
                default_linux_cross_compiler(&target_arch, &target_env, true)
            } else {
                None
            }
        });
    if let Some(cxx) = cxx_compiler {
        cfg_cmd.arg(format!("-DCMAKE_CXX_COMPILER={cxx}"));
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
