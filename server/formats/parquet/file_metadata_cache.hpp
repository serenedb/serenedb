////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/synchronization/mutex.h>

#include <memory>
#include <string>

#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/io/cache/validation.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/geometry.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

struct CachingFileHandle;
class ClientContext;
class ParquetEncryptionConfig;

enum class ParquetCacheValidity {
  VALID,
  INVALID,
  UNKNOWN,
};

//! A decoded footer: its views point into its bytes and its arena, which it
//! owns
struct ParquetFooterView {
  explicit ParquetFooterView(Allocator& allocator) : arena(allocator) {}

  //! The footer's bytes: a pin of them where they were read, or a copy where
  //! they span pins or fill little of theirs, or the plaintext of an encrypted
  //! footer
  FilePin pin;
  AllocatedData copy;
  const_data_ptr_t data = nullptr;
  idx_t size = 0;
  ArenaAllocator arena;
  duckdb_parquet::FileMetaData root;
  //! The crypto metadata of an encrypted footer, and the bytes it points into
  ResizeableBuffer crypto_bytes;
  duckdb_parquet::FileCryptoMetaData crypto;
};

class ParquetFileMetadataCache : public ObjectCacheEntry {
 public:
  using EncryptionKeyHash = irs::Digest<irs::Sha256::kDigestSize>;

  ParquetFileMetadataCache(std::unique_ptr<ParquetFooterView> footer,
                           CachingFileHandle& handle, bool encrypted,
                           const EncryptionKeyHash& encryption_key_hash,
                           idx_t footer_size);
  ~ParquetFileMetadataCache() override = default;

  //! The decoded footer, and its root
  std::unique_ptr<const ParquetFooterView> footer;
  const duckdb_parquet::FileMetaData* metadata;

  //! The crypto metadata of an encrypted footer, nullptr otherwise
  const duckdb_parquet::FileCryptoMetaData* crypto_metadata;
  //! SHA256 fingerprint of the footer encryption key used to decrypt the cached
  //! metadata Here we store the hash of the key to avoid key leak
  EncryptionKeyHash encryption_key_hash;

  //! Parquet footer size
  idx_t footer_size;

 public:
  idx_t GetEstimatedCacheMemory() const override;
  idx_t UnaccountedMemory() const override;

  const GeoParquetFileMetadata* GeoMetadata(const ClientContext& context) const;

  bool IsEncrypted() const { return crypto_metadata != nullptr; }
  bool CanUseMetadataStatistics(
    const std::shared_ptr<ParquetEncryptionConfig>& encryption_config,
    optional_ptr<const EncryptionKeyHash> encryption_key_hash = nullptr) const;
  static EncryptionKeyHash CreateEncryptionKeyHash(
    const ParquetEncryptionConfig& encryption_config);
  bool IsValid(CachingFileHandle& new_handle) const;
  //! Return if a cache entry is valid.
  ParquetCacheValidity IsValid(const OpenFileInfo& info,
                               ClientContext& context) const;

 private:
  CacheValidationInfo validation;
  mutable absl::Mutex _geo_lock;
  mutable std::unique_ptr<GeoParquetFileMetadata> _geo_metadata;
  mutable bool _geo_is_read = false;
};

}  // namespace duckdb
