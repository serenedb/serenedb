#pragma once

#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_file_identity.hpp"
#include <roaring/roaring64.h>

namespace duckdb {

struct RoaringBitmapFree {
	void operator()(roaring::api::roaring64_bitmap_t *bitmap) const {
		roaring::api::roaring64_bitmap_free(bitmap);
	}
};

using IcebergRowSet = std::unique_ptr<roaring::api::roaring64_bitmap_t, RoaringBitmapFree>;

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
	virtual void AddTo(roaring::api::roaring64_bitmap_t &rows) const = 0;

public:
	IcebergDeleteType type;
	//! Original file identities retained for invalidation when replacing a deletion vector.
	std::vector<IcebergFileIdentity> source_files;
};

} // namespace duckdb
