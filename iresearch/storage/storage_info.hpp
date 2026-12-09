//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/storage_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector_size.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/query_context.hpp"
#include "iresearch/storage/versions/storage_version.hpp"

namespace duckdb {

class QueryContext;

//! The standard row group size
#define DEFAULT_ROW_GROUP_SIZE 122880ULL
//! The definition of an invalid block
#define INVALID_BLOCK (-1)
//! The maximum block id is 2^62
#define MAXIMUM_BLOCK 4611686018427388000LL

//! The default block allocation size.
#define DEFAULT_BLOCK_ALLOC_SIZE 262144ULL
//! The default block header size.
#define DEFAULT_BLOCK_HEADER_STORAGE_SIZE 8ULL
//! The configurable block allocation size.

// Configurable block allocation size
#ifndef DUCKDB_BLOCK_HEADER_STORAGE_SIZE
#define DUCKDB_BLOCK_HEADER_STORAGE_SIZE DEFAULT_BLOCK_HEADER_STORAGE_SIZE
#endif

using block_id_t = int64_t;

struct Storage {
	//! The size of a hard disk sector, only really needed for Direct IO
	constexpr static idx_t SECTOR_SIZE = 4096U;
	//! The size of the headers. This should be small and written more or less atomically by the hard disk. We default
	//! to the page size, which is 4KB. (1 << 12)
	constexpr static idx_t FILE_HEADER_SIZE = 4096U;
	//! The maximum row group size
	constexpr static const idx_t MAX_ROW_GROUP_SIZE = 1ULL << 30ULL;
	//! The minimum block allocation size. This is the minimum size we test in our nightly tests.
	constexpr static idx_t MIN_BLOCK_ALLOC_SIZE = 16384ULL;
	//! The maximum block allocation size. This is the maximum size currently supported by duckdb.
	constexpr static idx_t MAX_BLOCK_ALLOC_SIZE = 262144ULL;
	//! The default block header size for blocks written to storage.
	constexpr static idx_t DEFAULT_BLOCK_HEADER_SIZE = sizeof(idx_t);
	//! The default block header size for blocks written to storage.
	constexpr static idx_t MAX_BLOCK_HEADER_SIZE = 128ULL;
	//! The default block size.
	constexpr static idx_t DEFAULT_BLOCK_SIZE = DEFAULT_BLOCK_ALLOC_SIZE - DEFAULT_BLOCK_HEADER_SIZE;

	//! Ensures that a user-provided block allocation size matches all requirements.
	static void VerifyBlockAllocSize(const idx_t block_alloc_size);
	static void VerifyBlockHeaderSize(const idx_t block_header_size);
};

struct StorageVersionInfo {
	// When the default storage version has to be updated, do it here
	static constexpr StorageVersion DEFAULT_STORAGE_VERSION_INFO = StorageVersion::V2_0_0;

	const char *version_name;
	StorageVersion storage_version;

	static string GetStorageVersionString(const StorageVersion &version);

	static constexpr StorageVersion GetStorageVersionDefault() {
		return DEFAULT_STORAGE_VERSION_INFO;
	};

	static constexpr idx_t GetStorageVersionDefaultInt() {
		return static_cast<idx_t>(DEFAULT_STORAGE_VERSION_INFO);
	};

	static constexpr StorageVersion Invalid() {
		return StorageVersion::INVALID;
	};

	static constexpr idx_t InvalidStorageVersionInt() {
		return static_cast<idx_t>(StorageVersion::INVALID);
	};
};

struct SerializationVersionInfo {
	const char *version_name;
	SerializationVersionDeprecated storage_version;

	static constexpr uint64_t GetSerializationVersionValue(SerializationVersionDeprecated version) {
		return static_cast<uint64_t>(version);
	}

	static constexpr uint64_t Invalid() {
		return GetSerializationVersionValue(SerializationVersionDeprecated::INVALID);
	};
};

static constexpr idx_t STORAGE_VERSION_SHIFT = 32;
static constexpr idx_t STORAGE_VERSION_SEQUENCE_MASK = (1ULL << STORAGE_VERSION_SHIFT) - 1;
constexpr idx_t DuckDBVersionNumber(StorageVersion version) {
	return static_cast<idx_t>(version) >> STORAGE_VERSION_SHIFT;
}
constexpr idx_t SereneDBVersionNumber(StorageVersion version) {
	return static_cast<idx_t>(version) & STORAGE_VERSION_SEQUENCE_MASK;
}
constexpr bool IsSereneDBStorageVersion(StorageVersion version) {
	return SereneDBVersionNumber(version) != 0;
}
constexpr StorageVersion NextDuckDBStorageVersion(StorageVersion version) {
	return static_cast<StorageVersion>((DuckDBVersionNumber(version) + 1) << STORAGE_VERSION_SHIFT);
}

constexpr idx_t StorageVersionToDisk(StorageVersion version) {
	return IsSereneDBStorageVersion(version) ? static_cast<idx_t>(version) : DuckDBVersionNumber(version);
}
constexpr StorageVersion StorageVersionFromDisk(idx_t on_disk) {
	return static_cast<StorageVersion>(on_disk <= STORAGE_VERSION_SEQUENCE_MASK ? on_disk << STORAGE_VERSION_SHIFT
	                                                                            : on_disk);
}
bool IsReadableStorageVersion(StorageVersion version);

//! The lower and upper bounds of the database storage format
inline constexpr auto DUCKDB_VERSION_LOWER = StorageVersion::V0_9_0;
inline constexpr auto DUCKDB_VERSION_UPPER = StorageVersion::DUCKDB_LATEST;
string GetDuckDBVersions(const StorageVersion version_number);
string GetStorageVersionNameInternal(const StorageVersion storage_version);
string GetStorageVersionName(const StorageVersion storage_version, const bool add_suffix);
idx_t GetSerializationVersionDeprecated(const char *version_string);
StorageVersion GetStorageVersion(const char *version_string);
vector<string> GetStorageCandidates();

//! The MainHeader is the first header of a DuckDB database file.
class MainHeader {
public:
	static constexpr idx_t MAGIC_BYTE_SIZE = 4;
	static constexpr idx_t MAGIC_BYTE_OFFSET = Storage::DEFAULT_BLOCK_HEADER_SIZE;
	//! The magic bytes in front of the file should be "DUCK".
	static constexpr char MAGIC_BYTES[] = "DUCK";

	//! The canary is a known plaintext for detecting wrong keys early.
	static constexpr idx_t CANARY_BYTE_SIZE = 8;
	//! Nonce, IV (nonce + counter) and tag length
	static constexpr uint64_t AES_NONCE_LEN = 12;
	static constexpr uint64_t AES_NONCE_LEN_DEPRECATED = 16;
	static constexpr uint64_t AES_IV_LEN = 16;
	static constexpr uint64_t AES_TAG_LEN = 16;
};

//! The DatabaseHeader contains information about the current state of the database. Every storage file has two
//! DatabaseHeaders. On startup, the DatabaseHeader with the highest iteration count is used as the active header. When
//! a checkpoint is performed, the active DatabaseHeader is switched by increasing the iteration count of the
//! DatabaseHeader.
struct DatabaseHeader {
	//! The iteration count, increases by 1 every time the storage is checkpointed.
	uint64_t iteration = 0;
	//! A pointer to the initial meta block
	idx_t meta_block = 0;
	//! A pointer to the block containing the free list
	idx_t free_list = 0;
	//! The number of blocks that is in the file as of this database header. If the file is larger than BLOCK_SIZE *
	//! block_count any blocks appearing AFTER block_count are implicitly part of the free_list.
	uint64_t block_count = 0;
	//! The allocation size of blocks in this database file. Defaults to default_block_alloc_size (DBConfig).
	idx_t block_alloc_size = 0;
	//! The vector size of the database file
	idx_t vector_size = 0;
	//! The storage compatibility version
	StorageVersion storage_compatibility = StorageVersion::INVALID;
};

//! Detect mismatching constant values when compiling

#if (DEFAULT_ROW_GROUP_SIZE % STANDARD_VECTOR_SIZE != 0)
#error The row group size must be a multiple of the vector size
#endif
#if (DEFAULT_ROW_GROUP_SIZE < STANDARD_VECTOR_SIZE)
#error Row groups must be able to hold at least one vector
#endif
#if (DEFAULT_BLOCK_ALLOC_SIZE & (DEFAULT_BLOCK_ALLOC_SIZE - 1) != 0)
#error The default block allocation size must be a power of two
#endif

} // namespace duckdb
