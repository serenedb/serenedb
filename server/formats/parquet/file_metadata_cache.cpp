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

#include "server/formats/parquet/file_metadata_cache.hpp"

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/io/cache/caching_file_system.hpp"
#include "iresearch/io/cache/external_file_cache_util.hpp"
#include "iresearch/io/cache/validation.hpp"
#include "iresearch/io/cache/validation_mode.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "server/formats/parquet/crypto.hpp"

namespace duckdb {

ParquetFileMetadataCache::ParquetFileMetadataCache(
  std::unique_ptr<ParquetFooterView> footer_p, CachingFileHandle& handle,
  bool encrypted, const EncryptionKeyHash& encryption_key_hash_p,
  idx_t footer_size)
  : footer(std::move(footer_p)),
    metadata(&footer->root),
    crypto_metadata(encrypted ? &footer->crypto : nullptr),
    encryption_key_hash(encryption_key_hash_p),
    footer_size(footer_size),
    validation(handle.GetValidationInfo()) {}

idx_t ParquetFileMetadataCache::GetEstimatedCacheMemory() const {
  return UnaccountedMemory() + footer->arena.AllocationSize() +
         footer->crypto_bytes.len +
         (footer->copy.IsAccounted() ? footer->size : 0);
}

idx_t ParquetFileMetadataCache::UnaccountedMemory() const {
  idx_t memory = sizeof(*this) + sizeof(ParquetFooterView);
  if (!footer->copy.IsAccounted()) {
    memory += footer->size;
  }
  {
    const absl::MutexLock guard{_geo_lock};
    memory += _geo_metadata ? _geo_metadata->MemoryUsage() : 0;
  }

  memory += validation.version_tag.size();

  return memory;
}

const GeoParquetFileMetadata* ParquetFileMetadataCache::GeoMetadata(
  const ClientContext& context) const {
  if (!GeoParquetFileMetadata::IsConversionEnabled(context)) {
    return nullptr;
  }
  const absl::MutexLock guard{_geo_lock};
  if (!_geo_is_read) {
    _geo_metadata = GeoParquetFileMetadata::TryRead(*metadata);
    _geo_is_read = true;
  }
  return _geo_metadata.get();
}

bool ParquetFileMetadataCache::IsEncrypted() const {
  return crypto_metadata != nullptr;
}

bool ParquetFileMetadataCache::CanUseMetadataStatistics(
  const std::shared_ptr<ParquetEncryptionConfig>& encryption_config,
  optional_ptr<const EncryptionKeyHash> provided_key_hash) const {
  if (!IsEncrypted()) {
    // This can run from planner paths before ParquetReader validates the
    // encryption configuration.
    return !encryption_config;
  }
  if (!encryption_config || !provided_key_hash) {
    return false;
  }
  return encryption_key_hash == *provided_key_hash;
}

ParquetFileMetadataCache::EncryptionKeyHash
ParquetFileMetadataCache::CreateEncryptionKeyHash(
  const ParquetEncryptionConfig& encryption_config) {
  irs::Sha256 hash;
  hash.Update(encryption_config.GetFooterKey());
  return hash.Finish();
}

bool ParquetFileMetadataCache::IsValid(CachingFileHandle& new_handle) const {
  return !new_handle.Validate() ||
         CacheValidation::IsValid(validation, new_handle.GetValidationInfo());
}

ParquetCacheValidity ParquetFileMetadataCache::IsValid(
  const OpenFileInfo& info, ClientContext& context) const {
  CacheValidationMode validation_mode =
    ExternalFileCacheUtil::GetCacheValidationMode(info, &context);
  if (validation_mode == CacheValidationMode::NO_VALIDATION) {
    return ParquetCacheValidity::VALID;
  }
  if (validation_mode == CacheValidationMode::VALIDATE_REMOTE &&
      !FileSystem::IsRemoteFile(info.path)) {
    return ParquetCacheValidity::VALID;
  }
  if (info.extended_info == nullptr) {
    return ParquetCacheValidity::UNKNOWN;
  }

  const auto& extended_info = *info.extended_info;
  if (!extended_info.last_modified) {
    return ParquetCacheValidity::UNKNOWN;
  }
  const auto current = ExternalFileCacheUtil::GetValidationInfo(extended_info);
  return CacheValidation::IsValid(validation, current)
           ? ParquetCacheValidity::VALID
           : ParquetCacheValidity::INVALID;
}

}  // namespace duckdb
