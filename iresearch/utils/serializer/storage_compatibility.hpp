//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/storage_compatibility.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/basics.hpp"
#include "iresearch/utils/serializer/storage_info.hpp"

namespace duckdb {

class StorageCompatibility {
public:
	static StorageCompatibility FromIndex(StorageVersion storage_version_p);
	static StorageCompatibility FromString(const std::string &input);
	static const StorageCompatibility &SereneDBLatest();

public:
	bool Compare(StorageVersion property_version) const;
	StorageVersion GetStorageVersionCompatibility() const;

public:
	//! The user provided version
	std::string version_name;
	//! The max storage version that should be serialized
	StorageVersion storage_version;

protected:
	StorageCompatibility() = default;
};

} // namespace duckdb
