use std::{env, path::PathBuf};

fn main() {
    println!("cargo:rerun-if-env-changed=WAMR_LIB_DIR");
    if env::var_os("CARGO_FEATURE_WAMR").is_none() {
        return;
    }

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let lib_dir = if let Some(dir) = env::var_os("WAMR_LIB_DIR").filter(|v| !v.is_empty()) {
        PathBuf::from(dir)
    } else {
        let sw = manifest_dir.join("../../target/wamr-build-1");
        if sw.join("libiwasm.a").exists() {
            sw
        } else {
            manifest_dir.join("../../target/wamr-build-0")
        }
    };

    let archive = lib_dir.join("libiwasm.a");
    if !archive.exists() {
        panic!(
            "WAMR feature enabled, but libiwasm.a not found in {}. \
             Set WAMR_LIB_DIR to the directory containing the WAMR static library.",
            lib_dir.display()
        );
    }

    println!("cargo:rerun-if-changed={}", archive.display());
    println!("cargo:rustc-link-search=native={}", lib_dir.display());
    println!("cargo:rustc-link-lib=static=iwasm");

    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os == "macos" {
        println!("cargo:rustc-link-lib=framework=Security");
        println!("cargo:rustc-link-lib=framework=CoreFoundation");
    } else if target_os == "linux" {
        println!("cargo:rustc-link-lib=pthread");
        println!("cargo:rustc-link-lib=dl");
        println!("cargo:rustc-link-lib=m");
    }
}
