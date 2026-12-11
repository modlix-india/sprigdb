// RocksDB on its own encrypted environment (SE2023; Kiran's E0-9 and E0-10
// approvals). RocksDB writes a prefix at the start of every file and runs
// every read and write through a cipher stream; this shim supplies both from
// callbacks into Rust (crates/sprig-engine/src/store/encenv.rs), which hold
// the keys and do the AES. Nothing here touches key material.
//
// The prefix is the sealed-file header of crates/sprig-engine/src/crypt/file.rs
// (64 bytes) padded to `prefix_len` (one page), so RocksDB's blocks stay page
// aligned on disk.
//
// Hook for the fault-injection shim (E0-10): `sprig_env_new` builds a
// FileSystem chain (default -> encrypted) and wraps it in an Env; a later
// fault-injection FileSystem goes between the two.

#include <cstdint>
#include <memory>
#include <string>

#include "rocksdb/env.h"
#include "rocksdb/env_encryption.h"
#include "rocksdb/file_system.h"

using ROCKSDB_NAMESPACE::BlockAccessCipherStream;
using ROCKSDB_NAMESPACE::EncryptionProvider;
using ROCKSDB_NAMESPACE::Env;
using ROCKSDB_NAMESPACE::EnvOptions;
using ROCKSDB_NAMESPACE::FileSystem;
using ROCKSDB_NAMESPACE::Slice;
using ROCKSDB_NAMESPACE::Status;

extern "C" {
// Callbacks into Rust. `ctx` is the Rust side's state; a cipher handle is
// one file's cipher.
struct sprig_enc_callbacks {
  void* ctx;
  // Fills a new file's prefix (`len` bytes). 0 on success.
  int (*new_prefix)(void* ctx, char* prefix, size_t len);
  // The cipher of a file whose prefix is `prefix`; null if it can't be had
  // (the error is logged on the Rust side).
  void* (*open_cipher)(void* ctx, const char* prefix, size_t len);
  // Encrypts or decrypts `len` bytes at plaintext offset `offset`.
  void (*apply)(void* cipher, uint64_t offset, char* data, size_t len);
  void (*free_cipher)(void* cipher);
  // Called once, when RocksDB lets the provider go.
  void (*free_ctx)(void* ctx);
};

// RocksDB's C API's handle (db/c.cc): an Env and whether it is the default.
struct rocksdb_env_t {
  Env* rep;
  bool is_default;
};
}

namespace {

class SprigStream : public BlockAccessCipherStream {
 public:
  SprigStream(const sprig_enc_callbacks* cb, void* cipher, size_t prefix_len)
      : cb_(cb), cipher_(cipher), prefix_len_(prefix_len) {}
  ~SprigStream() override { cb_->free_cipher(cipher_); }

  size_t BlockSize() override { return 16; }

  // RocksDB passes file offsets that include the prefix.
  Status Encrypt(uint64_t offset, char* data, size_t size) override {
    if (offset < prefix_len_) {
      return Status::Corruption("sprig encryption: a write inside the prefix");
    }
    cb_->apply(cipher_, offset - prefix_len_, data, size);
    return Status::OK();
  }
  Status Decrypt(uint64_t offset, char* data, size_t size) override {
    return Encrypt(offset, data, size);
  }

 protected:
  void AllocateScratch(std::string&) override {}
  Status EncryptBlock(uint64_t, char*, char*) override {
    return Status::NotSupported("sprig encryption: whole streams only");
  }
  Status DecryptBlock(uint64_t, char*, char*) override {
    return Status::NotSupported("sprig encryption: whole streams only");
  }

 private:
  const sprig_enc_callbacks* cb_;
  void* cipher_;
  size_t prefix_len_;
};

class SprigProvider : public EncryptionProvider {
 public:
  SprigProvider(const sprig_enc_callbacks& cb, size_t prefix_len)
      : cb_(cb), prefix_len_(prefix_len) {}
  ~SprigProvider() override { cb_.free_ctx(cb_.ctx); }

  const char* Name() const override { return "SprigEncryption"; }
  size_t GetPrefixLength() const override { return prefix_len_; }

  Status CreateNewPrefix(const std::string&, char* prefix,
                         size_t len) const override {
    if (cb_.new_prefix(cb_.ctx, prefix, len) != 0) {
      return Status::IOError("sprig encryption: can't make a file's header");
    }
    return Status::OK();
  }

  Status AddCipher(const std::string&, const char*, size_t, bool) override {
    return Status::NotSupported("sprig encryption: keys come from the keyring");
  }

  Status CreateCipherStream(
      const std::string& fname, const EnvOptions&, Slice& prefix,
      std::unique_ptr<BlockAccessCipherStream>* result) override {
    void* c = cb_.open_cipher(cb_.ctx, prefix.data(), prefix.size());
    if (c == nullptr) {
      return Status::Corruption("sprig encryption: no key opens " + fname);
    }
    result->reset(new SprigStream(&cb_, c, prefix_len_));
    return Status::OK();
  }

 private:
  sprig_enc_callbacks cb_;
  size_t prefix_len_;
};

}  // namespace

extern "C" {

// A new Env over the default one whose files are encrypted through `cb`
// (taken by value; `cb.free_ctx` runs when the Env is destroyed). Null on
// failure, after which `cb.free_ctx` has run.
rocksdb_env_t* sprig_env_new(sprig_enc_callbacks cb, size_t prefix_len) {
  auto provider = std::make_shared<SprigProvider>(cb, prefix_len);
  std::shared_ptr<FileSystem> fs = FileSystem::Default();
  // E0-10's fault-injection FileSystem will wrap `fs` here.
  std::shared_ptr<FileSystem> enc =
      ROCKSDB_NAMESPACE::NewEncryptedFS(fs, provider);
  if (!enc) {
    return nullptr;
  }
  std::unique_ptr<Env> env = ROCKSDB_NAMESPACE::NewCompositeEnv(enc);
  if (!env) {
    return nullptr;
  }
  auto* out = new rocksdb_env_t;
  out->rep = env.release();
  out->is_default = false;
  return out;
}

}  // extern "C"
