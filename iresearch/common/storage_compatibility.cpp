#include "iresearch/common/storage_compatibility.hpp"
#include "iresearch/storage/storage_info.hpp"
#include "iresearch/common/optional_idx.hpp"

#include <absl/strings/str_join.h>

namespace duckdb {

StorageCompatibility StorageCompatibility::FromIndex(StorageVersion storage_version_p) {
	StorageCompatibility result;

	result.storage_version = storage_version_p;
	result.version_name = StorageVersionInfo::GetStorageVersionString(storage_version_p);
	result.manually_set = false;
	return result;
}

StorageCompatibility StorageCompatibility::FromString(const std::string &input) {
	if (input.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Version string can not be empty"));
	}

	auto storage_version = GetStorageVersion(input.c_str());
	if (storage_version == StorageVersion::INVALID) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("The version string '", input, "' is not a known storage version, valid options are: ",
		                        absl::StrJoin(GetStorageCandidates(), ", ")));
	}
	if (!IsReadableStorageVersion(storage_version)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("The storage version '", input,
		                        "' can no longer be read by this version of SereneDB, which reads serenedb versions ",
		                        StorageVersionInfo::GetStorageVersionString(SDB_VERSION_LOWER), " through ",
		                        StorageVersionInfo::GetStorageVersionString(SDB_VERSION_UPPER)));
	}
	StorageCompatibility result;
	result.version_name = input;
	result.storage_version = storage_version;
	result.manually_set = true;
	return result;
}

const StorageCompatibility &StorageCompatibility::SereneDBLatest() {
	static const StorageCompatibility latest_compatibility = [] {
		auto res = FromString("sdb_latest");
		res.manually_set = false;
		return res;
	}();
	return latest_compatibility;
}

bool StorageCompatibility::Compare(StorageVersion property_version) const {
	return property_version <= storage_version;
}

StorageVersion StorageCompatibility::GetStorageVersionCompatibility() const {
	return storage_version;
}

} // namespace duckdb
