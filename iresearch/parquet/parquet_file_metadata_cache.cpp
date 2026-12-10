#include "iresearch/parquet/parquet_file_metadata_cache.hpp"

#include <memory>
#include <unordered_map>
#include <utility>

#include "iresearch/common/enums/cache_validation_mode.hpp"
#include "iresearch/common/encryption_state.hpp"
#include "iresearch/storage/external_file_cache/cache_validation.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache_util.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/shared_ptr_ipp.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parquet/parquet_crypto.hpp"

namespace duckdb {

ParquetFileMetadataCache::ParquetFileMetadataCache(unique_ptr<ParquetFooterView> footer_p, CachingFileHandle &handle,
                                                   unique_ptr<GeoParquetFileMetadata> geo_metadata, bool encrypted,
                                                   string encryption_key_hash_p, idx_t footer_size)
    : footer(std::move(footer_p)), metadata(&footer->root), geo_metadata(std::move(geo_metadata)),
      crypto_metadata(encrypted ? &footer->crypto : nullptr), encryption_key_hash(std::move(encryption_key_hash_p)),
      footer_size(footer_size), validation(handle.GetValidationInfo()) {
}

string ParquetFileMetadataCache::ObjectType() {
	return "parquet_metadata";
}

string ParquetFileMetadataCache::GetObjectType() {
	return ObjectType();
}

optional_idx ParquetFileMetadataCache::GetEstimatedCacheMemory() const {
	// Base memory consumption
	idx_t memory = sizeof(*this);

	memory += sizeof(ParquetFooterView) + footer->size + footer->arena.SizeInBytes();
	if (geo_metadata) {
		memory +=
		    sizeof(GeoParquetFileMetadata) + geo_metadata->GetColumnMeta().size() * sizeof(GeoParquetColumnMetadata);
	}
	memory += footer->crypto_bytes.len;

	memory += encryption_key_hash.size();
	memory += validation.version_tag.size();

	return memory;
}

bool ParquetFileMetadataCache::IsEncrypted() const {
	return crypto_metadata != nullptr;
}

bool ParquetFileMetadataCache::CanUseMetadataStatistics(const shared_ptr<ParquetEncryptionConfig> &encryption_config,
                                                        optional_ptr<const string> provided_key_hash) const {
	if (!IsEncrypted()) {
		// This can run from planner paths before ParquetReader validates the encryption configuration.
		return !encryption_config;
	}
	if (!encryption_config || !provided_key_hash) {
		return false;
	}
	return encryption_key_hash == *provided_key_hash;
}

string ParquetFileMetadataCache::CreateEncryptionKeyHash(const ParquetEncryptionConfig &encryption_config,
                                                         const EncryptionUtil &encryption_util) {
	string result(CryptoHash::GetHexDigestSize(CryptoHashFunction::SHA256), '\0');
	const auto &footer_key = encryption_config.GetFooterKey();
	encryption_util.HashHex(CryptoHashFunction::SHA256, const_data_ptr_cast(footer_key.data()), footer_key.size(),
	                        &result[0]);
	return result;
}

bool ParquetFileMetadataCache::IsValid(CachingFileHandle &new_handle) const {
	return !new_handle.Validate() || CacheValidation::IsValid(validation, new_handle.GetValidationInfo());
}

ParquetCacheValidity ParquetFileMetadataCache::IsValid(const OpenFileInfo &info, ClientContext &context) const {
	CacheValidationMode validation_mode = ExternalFileCacheUtil::GetCacheValidationMode(info, &context, *context.db);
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
	CacheValidationInfo current;
	if (!extended_info.TryGetOption("last_modified", current.last_modified)) {
		return ParquetCacheValidity::UNKNOWN;
	}
	extended_info.TryGetOption("etag", current.version_tag);
	idx_t file_size;
	if (extended_info.TryGetOption("file_size", file_size)) {
		current.file_size = file_size;
	}
	return CacheValidation::IsValid(validation, current) ? ParquetCacheValidity::VALID : ParquetCacheValidity::INVALID;
}

} // namespace duckdb
