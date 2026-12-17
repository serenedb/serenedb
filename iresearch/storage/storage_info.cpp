#include "iresearch/storage/storage_info.hpp"

#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/storage/versions/storage_version_names.hpp"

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
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Invalid storage version ", version));
}

std::vector<std::string_view> GetStorageCandidates() {
	std::vector<std::string_view> candidates;
	for (idx_t i = 0; storage_version_info[i].version_name; i++) {
		candidates.push_back(storage_version_info[i].version_name);
	}
	return candidates;
}

void Storage::VerifyBlockAllocSize(const idx_t block_alloc_size) {
	if (!IsPowerOfTwo(block_alloc_size)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("the block size must be a power of two, got ", block_alloc_size));
	}
	if (block_alloc_size < MIN_BLOCK_ALLOC_SIZE) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("the block size must be greater or equal than the minimum block size of ",
		                        MIN_BLOCK_ALLOC_SIZE, ", got ", block_alloc_size));
	}
	if (block_alloc_size > MAX_BLOCK_ALLOC_SIZE) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("the block size must be lesser or equal than the maximum block size of ",
		                        MAX_BLOCK_ALLOC_SIZE, ", got ", block_alloc_size));
	}
	auto max_value = NumericCast<idx_t>(NumericLimits<int32_t>().Maximum());
	if (block_alloc_size > max_value) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("the block size must not be greater than the maximum 32-bit signed integer value of ",
		                        max_value, ", got ", block_alloc_size));
	}
}

} // namespace duckdb
