#include "iresearch/storage/storage_info.hpp"

#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/storage/storage_manager.hpp"
#include "iresearch/storage/versions/storage_version_names.hpp"

namespace duckdb {
constexpr idx_t Storage::MAX_ROW_GROUP_SIZE;
constexpr idx_t Storage::MAX_BLOCK_ALLOC_SIZE;
constexpr idx_t Storage::MIN_BLOCK_ALLOC_SIZE;
constexpr idx_t Storage::DEFAULT_BLOCK_HEADER_SIZE;
constexpr uint64_t MainHeader::DEFAULT_ENCRYPTION_KEY_LENGTH;

inline constexpr idx_t DUCKDB_VERSION_NUMBER_DEFAULT =
    DuckDBVersionNumber(StorageVersionInfo::GetStorageVersionDefault());
inline constexpr idx_t DUCKDB_VERSION_NUMBER_LOWER = DuckDBVersionNumber(DUCKDB_VERSION_LOWER);
inline constexpr idx_t DUCKDB_VERSION_NUMBER_UPPER = DuckDBVersionNumber(DUCKDB_VERSION_UPPER);
inline constexpr idx_t SERENEDB_VERSION_NUMBER_LOWER = SereneDBVersionNumber(SDB_VERSION_LOWER);
inline constexpr idx_t SERENEDB_VERSION_NUMBER_UPPER = SereneDBVersionNumber(SDB_VERSION_UPPER);

static_assert(DUCKDB_VERSION_NUMBER_LOWER <= DUCKDB_VERSION_NUMBER_DEFAULT);
static_assert(DUCKDB_VERSION_NUMBER_DEFAULT <= DUCKDB_VERSION_NUMBER_UPPER);
static_assert(IsSereneDBStorageVersion(SDB_VERSION_LOWER));
static_assert(SERENEDB_VERSION_NUMBER_LOWER <= SERENEDB_VERSION_NUMBER_UPPER);

bool IsReadableStorageVersion(const StorageVersion version) {
	const auto duckdb_version = DuckDBVersionNumber(version);
	if (duckdb_version < DUCKDB_VERSION_NUMBER_LOWER || DUCKDB_VERSION_NUMBER_UPPER < duckdb_version) {
		return false;
	}
	const auto serenedb_version = SereneDBVersionNumber(version);
	if (serenedb_version == 0) {
		return true;
	}
	if (serenedb_version < SERENEDB_VERSION_NUMBER_LOWER || SERENEDB_VERSION_NUMBER_UPPER < serenedb_version) {
		return false;
	}
	return true;
}

const StorageVersionInfo *GetStorageVersionInfo() {
	return storage_version_info;
}

string GetStorageVersionNameInternal(const StorageVersion storage_version) {
	if (StorageManager::IsPriorToVersion(StorageVersion::V1_2_0, storage_version)) {
		return "v0.10.2";
	}

	StorageVersion min_version = StorageVersion::INVALID;
	for (idx_t i = 0; storage_version_info[i].version_name; i++) {
		if (strcmp(storage_version_info[i].version_name, "latest") == 0 ||
		    strcmp(storage_version_info[i].version_name, "sdb_latest") == 0) {
			continue;
		}
		if (storage_version_info[i].storage_version != storage_version) {
			continue;
		}
		if (min_version == StorageVersion::INVALID) {
			min_version = storage_version_info[i].storage_version;
		}
	}
	if (min_version == StorageVersion::INVALID) {
		D_ASSERT(0);
		return "";
	}

	return StorageVersionInfo::GetStorageVersionString(storage_version);
}

string GetStorageVersionName(const StorageVersion storage_version, const bool add_suffix) {
	if (StorageManager::IsPriorToVersion(StorageVersion::V1_2_0, storage_version)) {
		// special handling for lower storage versions
		return "v1.0.0+";
	}

	auto name = GetStorageVersionNameInternal(storage_version);
	if (name.empty()) {
		return "--UNKNOWN--";
	}

	if (add_suffix) {
		name += "+";
	}

	return name;
}

idx_t GetSerializationVersionDeprecated(const char *version_string) {
	for (idx_t i = 0; serialization_version_info[i].version_name; i++) {
		if (!strcmp(serialization_version_info[i].version_name, version_string)) {
			return SerializationVersionInfo::GetSerializationVersionValue(
			    serialization_version_info[i].storage_version);
		}
	}
	if (GetStorageVersion(version_string) != StorageVersion::INVALID) {
		return SerializationVersionInfo::GetSerializationVersionValue(SerializationVersionDeprecated::V0_10_2);
	}
	// Unknown/future version
	return SerializationVersionInfo::Invalid();
}

StorageVersion GetStorageVersionValue(const char *version_string) {
	for (idx_t i = 0; storage_version_info[i].version_name; i++) {
		if (!strcmp(storage_version_info[i].version_name, version_string)) {
			return storage_version_info[i].storage_version;
		}
	}
	return StorageVersionInfo::Invalid();
}

StorageVersion GetStorageVersion(const char *version_string) {
	for (idx_t i = 0; storage_version_info[i].version_name; i++) {
		if (!strcmp(storage_version_info[i].version_name, version_string)) {
			auto version = GetStorageVersionValue(version_string);
			if (version != StorageVersion::INVALID) {
				return version;
			}
		}
	}
	return StorageVersion::INVALID;
}

string StorageVersionInfo::GetStorageVersionString(const StorageVersion &version) {
	for (idx_t i = 0; storage_version_info[i].version_name; i++) {
		if (storage_version_info[i].storage_version == version) {
			return storage_version_info[i].version_name;
		}
	}
	throw InvalidInputException("Invalid storage version %llu", version);
}

vector<string> GetStorageCandidates() {
	vector<string> candidates;
	for (idx_t i = 0; storage_version_info[i].version_name; i++) {
		candidates.push_back(storage_version_info[i].version_name);
	}
	return candidates;
}

string GetDuckDBVersions(const StorageVersion version_number) {
	vector<string> versions;
	for (idx_t i = 0; storage_version_info[i].version_name; i++) {
		if (version_number == storage_version_info[i].storage_version) {
			versions.push_back(string(storage_version_info[i].version_name));
		}
	}
	if (versions.empty()) {
		return string();
	}
	string result;
	for (idx_t i = 0; i < versions.size(); i++) {
		string sep = "";
		if (i) {
			sep = i + 1 == versions.size() ? " or " : ", ";
		}
		result += sep;
		result += versions[i];
	}
	return result;
}

void Storage::VerifyBlockAllocSize(const idx_t block_alloc_size) {
	if (!IsPowerOfTwo(block_alloc_size)) {
		throw InvalidInputException("the block size must be a power of two, got %llu", block_alloc_size);
	}
	if (block_alloc_size < MIN_BLOCK_ALLOC_SIZE) {
		throw InvalidInputException(
		    "the block size must be greater or equal than the minimum block size of %llu, got %llu",
		    MIN_BLOCK_ALLOC_SIZE, block_alloc_size);
	}
	if (block_alloc_size > MAX_BLOCK_ALLOC_SIZE) {
		throw InvalidInputException(
		    "the block size must be lesser or equal than the maximum block size of %llu, got %llu",
		    MAX_BLOCK_ALLOC_SIZE, block_alloc_size);
	}
	auto max_value = NumericCast<idx_t>(NumericLimits<int32_t>().Maximum());
	if (block_alloc_size > max_value) {
		throw InvalidInputException(
		    "the block size must not be greater than the maximum 32-bit signed integer value of %llu, got %llu",
		    max_value, block_alloc_size);
	}
}

void Storage::VerifyBlockHeaderSize(const idx_t block_header_size) {
	if ((block_header_size & 7) != 0) {
		// Alignment to 8 bytes is necessary for computing the checksum
		throw InvalidInputException("the block size must a multiple of 8, got %llu", block_header_size);
	}
	if (block_header_size < DEFAULT_BLOCK_HEADER_SIZE) {
		throw InvalidInputException(
		    "the block header size must be greater or equal than the default block header of %llu, got %llu",
		    DEFAULT_BLOCK_HEADER_SIZE, block_header_size);
	}
	if (block_header_size > MAX_BLOCK_HEADER_SIZE) {
		throw InvalidInputException(
		    "the block header size must be lesser or equal than the maximum block size of %llu, got %llu",
		    MAX_BLOCK_ALLOC_SIZE, block_header_size);
	}
}

} // namespace duckdb
