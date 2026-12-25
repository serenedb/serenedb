#pragma once

#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_file_identity.hpp"

namespace duckdb {

enum class IcebergDeleteType : uint8_t { POSITIONAL_DELETE, DELETION_VECTOR };

struct IcebergDeleteData {
public:
	IcebergDeleteData(IcebergDeleteType type, const IcebergFileIdentity &file) : type(type) {
		source_files.push_back(file);
	}
	virtual ~IcebergDeleteData() {
	}

public:
	virtual std::unique_ptr<DeleteFilter> ToFilter() const = 0;
	virtual void ToSet(std::set<idx_t> &out) const = 0;

public:
	IcebergDeleteType type;
	//! Original file identities retained for invalidation when replacing a deletion vector.
	std::vector<IcebergFileIdentity> source_files;
};

} // namespace duckdb
