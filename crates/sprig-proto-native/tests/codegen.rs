//! The generated code in `src/gen/` matches `proto/`.
//!
//! Building the workspace needs no `protoc`: the prost output is checked in.
//! This test regenerates it into a scratch directory with `protoc` and
//! compares; with `SPRIG_NATIVE_REGEN=1` it writes the new file into
//! `src/gen/` instead. Without `protoc` on the path it skips.

use std::path::PathBuf;

const PROTO: &str = "sprig/native/v1/native.proto";
const OUT: &str = "sprig.native.v1.rs";

fn crate_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn have_protoc() -> bool {
    let protoc = std::env::var_os("PROTOC").unwrap_or_else(|| "protoc".into());
    std::process::Command::new(protoc)
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
}

#[test]
fn generated_code_is_current() {
    if !have_protoc() {
        eprintln!("skipped: no protoc on the path");
        return;
    }
    let root = crate_dir().join("proto");
    let scratch = std::env::temp_dir().join(format!("sprig-native-gen-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&scratch);
    std::fs::create_dir_all(&scratch).expect("scratch dir");
    tonic_prost_build::configure()
        .build_server(false)
        .build_client(false)
        .build_transport(false)
        .emit_rerun_if_changed(false)
        .out_dir(&scratch)
        .compile_protos(&[root.join(PROTO)], &[root])
        .expect("protoc and tonic-prost-build");
    let new = std::fs::read(scratch.join(OUT)).expect("generated file");
    let _ = std::fs::remove_dir_all(&scratch);
    let path = crate_dir().join("src/gen").join(OUT);
    if std::env::var_os("SPRIG_NATIVE_REGEN").is_some() {
        std::fs::write(&path, &new).expect("write src/gen");
        return;
    }
    let old = std::fs::read(&path).unwrap_or_default();
    assert!(
        old == new,
        "src/gen/{OUT} is stale: run SPRIG_NATIVE_REGEN=1 cargo test -p sprig-proto-native --test codegen"
    );
}
