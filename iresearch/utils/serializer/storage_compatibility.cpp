#include "iresearch/utils/serializer/storage_compatibility.hpp"
#include "iresearch/utils/serializer/storage_info.hpp"
#include "iresearch/utils/optional_idx.hpp"

#include <absl/strings/str_join.h>

namespace duckdb {

StorageCompatibility StorageCompatibility::FromIndex(StorageVersion storage_version_p) {
	StorageCompatibility result;

	result.storage_version = storage_version_p;
	result.version_name = StorageVersionInfo::GetStorageVersionString(storage_version_p);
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
	return result;
}

const StorageCompatibility &StorageCompatibility::SereneDBLatest() {
	static const auto latest_compatibility = FromString("sdb_latest");
	return latest_compatibility;
}

bool StorageCompatibility::Compare(StorageVersion property_version) const {
	return property_version <= storage_version;
}

StorageVersion StorageCompatibility::GetStorageVersionCompatibility() const {
	return storage_version;
}

} // namespace duckdb
