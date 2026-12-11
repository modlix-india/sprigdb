//! Builds RocksDB's encrypted-environment shim (`src/store/encenv.cc`,
//! SE2023; Kiran's E0-9 and E0-10 approvals) against the RocksDB headers
//! `rust-librocksdb-sys` builds from (`DEP_ROCKSDB_INCLUDE`), with its flags:
//! C++20 and no RTTI.

fn main() {
    println!("cargo:rerun-if-changed=src/store/encenv.cc");
    println!("cargo:rerun-if-env-changed=DEP_ROCKSDB_INCLUDE");
    let include = std::env::var("DEP_ROCKSDB_INCLUDE").unwrap_or_else(|_| {
        panic!(
            "sprig-engine: DEP_ROCKSDB_INCLUDE is not set: rust-librocksdb-sys must be a direct \
             dependency (it exports RocksDB's headers for the encryption shim, SE2023)"
        )
    });
    let mut b = cc::Build::new();
    b.cpp(true)
        .file("src/store/encenv.cc")
        .include(&include)
        .flag_if_supported("-std=c++20")
        .flag_if_supported("-fno-rtti")
        .warnings(false);
    if let Err(e) = b.try_get_compiler() {
        panic!(
            "sprig-engine: no C++ compiler for RocksDB's encryption shim (SE2023): {e}. \
             Install one (the same one that builds RocksDB: c++, clang++ or g++), or set CXX."
        );
    }
    if let Err(e) = b.try_compile("sprig_encenv") {
        panic!("sprig-engine: building RocksDB's encryption shim (SE2023) failed: {e}");
    }
}
