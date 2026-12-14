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
		throw InvalidInputException("Version string can not be empty");
	}

	auto storage_version = GetStorageVersion(input.c_str());
	if (storage_version == StorageVersion::INVALID) {
		throw InvalidInputException("The version string '%s' is not a known storage version, valid options are: %s",
		                            input, absl::StrJoin(GetStorageCandidates(), ", "));
	}
	if (!IsReadableStorageVersion(storage_version)) {
		throw InvalidInputException(
		    "The storage version '%s' can no longer be read by this version of SereneDB, which reads serenedb "
		    "versions %s through %s",
		    input, StorageVersionInfo::GetStorageVersionString(SDB_VERSION_LOWER),
		    StorageVersionInfo::GetStorageVersionString(SDB_VERSION_UPPER));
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
