//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_file_metadata_cache.hpp
//
//
//===----------------------------------------------------------------------===//
#pragma once

#include <string>

#include "iresearch/duckdb.hpp"
#include "iresearch/storage/external_file_cache/cache_validation.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache.hpp"
#include "iresearch/storage/object_cache.hpp"
#include "iresearch/parquet/parquet_geometry.hpp"
#include "parquet_types.h"
#include "iresearch/parquet/resizable_buffer.hpp"
#include "iresearch/common/open_file_info.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include <memory>

namespace duckdb {
struct CachingFileHandle;
class ClientContext;
class EncryptionUtil;
class ParquetEncryptionConfig;

enum class ParquetCacheValidity { VALID, INVALID, UNKNOWN };

//! A decoded footer: its views point into its bytes and its arena, which it owns
struct ParquetFooterView {
	explicit ParquetFooterView(irs::TrackedAllocator<> allocator) : arena(allocator) {
	}

	//! The footer's bytes: a pin of them where they were read, or a copy where they span pins or fill little of
	//! theirs, or the plaintext of an encrypted footer
	FilePin pin;
	AllocatedData copy;
	const_data_ptr_t data = nullptr;
	idx_t size = 0;
	irs::ArenaAllocator arena;
	duckdb_parquet::FileMetaData root;
	//! The crypto metadata of an encrypted footer, and the bytes it points into
	ResizeableBuffer crypto_bytes;
	duckdb_parquet::FileCryptoMetaData crypto;
};

class ParquetFileMetadataCache : public ObjectCacheEntry {
public:
	ParquetFileMetadataCache(std::unique_ptr<ParquetFooterView> footer, CachingFileHandle &handle,
	                         std::unique_ptr<GeoParquetFileMetadata> geo_metadata, bool encrypted,
	                         std::string encryption_key_hash, idx_t footer_size);
	~ParquetFileMetadataCache() override = default;

	//! The decoded footer, and its root
	std::unique_ptr<const ParquetFooterView> footer;
	const duckdb_parquet::FileMetaData *metadata;

	//! GeoParquet metadata
	std::unique_ptr<GeoParquetFileMetadata> geo_metadata;

	//! The crypto metadata of an encrypted footer, nullptr otherwise
	const duckdb_parquet::FileCryptoMetaData *crypto_metadata;
	//! SHA256 fingerprint of the footer encryption key used to decrypt the cached metadata
	//! Here we store the hash of the key to avoid key leak
	std::string encryption_key_hash;

	//! Parquet footer size
	idx_t footer_size;

public:
	static std::string ObjectType();
	std::string GetObjectType() override;
	optional_idx GetEstimatedCacheMemory() const override;
	bool CountsOwnMemory() const override {
		return true;
	}

	bool IsEncrypted() const;
	bool CanUseMetadataStatistics(const std::shared_ptr<ParquetEncryptionConfig> &encryption_config,
	                              optional_ptr<const std::string> encryption_key_hash = nullptr) const;
	static std::string CreateEncryptionKeyHash(const ParquetEncryptionConfig &encryption_config,
	                                      const EncryptionUtil &encryption_util);
	bool IsValid(CachingFileHandle &new_handle) const;
	//! Return if a cache entry is valid.
	ParquetCacheValidity IsValid(const OpenFileInfo &info, ClientContext &context) const;

private:
	CacheValidationInfo validation;
};

} // namespace duckdb
