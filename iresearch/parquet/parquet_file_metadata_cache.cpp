////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/parquet/parquet_file_metadata_cache.hpp"

#include <memory>
#include <utility>

#include "iresearch/common/enums/cache_validation_mode.hpp"
#include "iresearch/storage/external_file_cache/cache_validation.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache_util.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/types/value.hpp"
#include <vector>
#include "iresearch/main/client_context.hpp"
#include "iresearch/parquet/parquet_crypto.hpp"
#include "iresearch/utils/crypto_hash.hpp"

namespace duckdb {

ParquetFileMetadataCache::ParquetFileMetadataCache(std::unique_ptr<ParquetFooterView> footer_p, CachingFileHandle &handle,
                                                   std::unique_ptr<GeoParquetFileMetadata> geo_metadata, bool encrypted,
                                                   const EncryptionKeyHash &encryption_key_hash_p, idx_t footer_size)
    : footer(std::move(footer_p)), metadata(&footer->root), geo_metadata(std::move(geo_metadata)),
      crypto_metadata(encrypted ? &footer->crypto : nullptr), encryption_key_hash(encryption_key_hash_p),
      footer_size(footer_size), validation(handle.GetValidationInfo()) {
}

idx_t ParquetFileMetadataCache::GetEstimatedCacheMemory() const {
	return UnaccountedMemory() + footer->arena.AllocationSize() + footer->crypto_bytes.len +
	       (footer->copy.IsAccounted() ? footer->size : 0);
}

idx_t ParquetFileMetadataCache::UnaccountedMemory() const {
	idx_t memory = sizeof(*this) + sizeof(ParquetFooterView);
	if (!footer->copy.IsAccounted()) {
		memory += footer->size;
	}
	if (geo_metadata) {
		memory +=
		    sizeof(GeoParquetFileMetadata) + geo_metadata->GetColumnMeta().size() * sizeof(GeoParquetColumnMetadata);
	}

	memory += validation.version_tag.size();

	return memory;
}

bool ParquetFileMetadataCache::IsEncrypted() const {
	return crypto_metadata != nullptr;
}

bool ParquetFileMetadataCache::CanUseMetadataStatistics(const std::shared_ptr<ParquetEncryptionConfig> &encryption_config,
                                                        optional_ptr<const EncryptionKeyHash> provided_key_hash) const {
	if (!IsEncrypted()) {
		// This can run from planner paths before ParquetReader validates the encryption configuration.
		return !encryption_config;
	}
	if (!encryption_config || !provided_key_hash) {
		return false;
	}
	return encryption_key_hash == *provided_key_hash;
}

ParquetFileMetadataCache::EncryptionKeyHash
ParquetFileMetadataCache::CreateEncryptionKeyHash(const ParquetEncryptionConfig &encryption_config) {
	irs::Sha256 hash;
	hash.Update(encryption_config.GetFooterKey());
	return hash.Finish();
}

bool ParquetFileMetadataCache::IsValid(CachingFileHandle &new_handle) const {
	return !new_handle.Validate() || CacheValidation::IsValid(validation, new_handle.GetValidationInfo());
}

ParquetCacheValidity ParquetFileMetadataCache::IsValid(const OpenFileInfo &info, ClientContext &context) const {
	CacheValidationMode validation_mode = ExternalFileCacheUtil::GetCacheValidationMode(info, &context);
	if (validation_mode == CacheValidationMode::NO_VALIDATION) {
		return ParquetCacheValidity::VALID;
	}
	if (validation_mode == CacheValidationMode::VALIDATE_REMOTE && !FileSystem::IsRemoteFile(info.path)) {
		return ParquetCacheValidity::VALID;
	}
	if (info.extended_info == nullptr) {
		return ParquetCacheValidity::UNKNOWN;
	}

	const auto &extended_info = *info.extended_info;
	if (!extended_info.last_modified) {
		return ParquetCacheValidity::UNKNOWN;
	}
	CacheValidationInfo current;
	current.last_modified = *extended_info.last_modified;
	current.version_tag = extended_info.etag.value_or(std::string());
	current.file_size = extended_info.file_size;
	return CacheValidation::IsValid(validation, current) ? ParquetCacheValidity::VALID : ParquetCacheValidity::INVALID;
}

} // namespace duckdb
