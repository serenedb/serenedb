#include "iresearch/storage/storage_info.hpp"

#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/storage/versions/storage_version_names.hpp"

#include <bit>

namespace duckdb {
constexpr idx_t Storage::MAX_ROW_GROUP_SIZE;
constexpr idx_t Storage::MAX_BLOCK_ALLOC_SIZE;
constexpr idx_t Storage::MIN_BLOCK_ALLOC_SIZE;
constexpr idx_t Storage::DEFAULT_BLOCK_HEADER_SIZE;

static_assert(SDB_VERSION_LOWER <= SDB_VERSION_UPPER);

bool IsReadableStorageVersion(const StorageVersion version) {
	return SDB_VERSION_LOWER <= version && version <= SDB_VERSION_UPPER;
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

std::string_view StorageVersionInfo::GetStorageVersionString(const StorageVersion &version) {
	for (idx_t i = 0; storage_version_info[i].version_name; i++) {
		if (storage_version_info[i].storage_version == version) {
			return storage_version_info[i].version_name;
		}
	}
	throw InvalidInputException("Invalid storage version %llu", version);
}

std::vector<std::string_view> GetStorageCandidates() {
	std::vector<std::string_view> candidates;
	for (idx_t i = 0; storage_version_info[i].version_name; i++) {
		candidates.push_back(storage_version_info[i].version_name);
	}
	return candidates;
}

void Storage::VerifyBlockAllocSize(const idx_t block_alloc_size) {
	if (!std::has_single_bit(block_alloc_size)) {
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
	auto max_value = NumericCast<idx_t>(std::numeric_limits<int32_t>::max());
	if (block_alloc_size > max_value) {
		throw InvalidInputException(
		    "the block size must not be greater than the maximum 32-bit signed integer value of %llu, got %llu",
		    max_value, block_alloc_size);
	}
}

} // namespace duckdb
