#pragma once

#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/iceberg/core/deletes/iceberg_delete_data.hpp"
#include <roaring/roaring.hh>
#include "iresearch/common/mutex.hpp"

namespace duckdb {

struct IcebergDeletionVectorData : public enable_shared_from_this<IcebergDeletionVectorData>, IcebergDeleteData {
public:
	IcebergDeletionVectorData(const IcebergFileIdentity &file)
	    : IcebergDeleteData(IcebergDeleteType::DELETION_VECTOR, file) {
	}
	virtual ~IcebergDeletionVectorData() override {
	}

public:
	static shared_ptr<IcebergDeletionVectorData> FromBlob(const IcebergFileIdentity &file, const_data_ptr_t blob_start,
	                                                      idx_t blob_length);
	static vector<data_t> ToBlob(const unordered_map<int32_t, roaring::Roaring> &bitmaps);
	//! Wrap a `deletion-vector-v1` blob (from ToBlob) in a spec-compliant Puffin file
	//! container: leading magic + blob + footer. The blob is placed at offset 4 (right
	//! after the leading magic), so the manifest entry's content_offset must be set to 4.
	static vector<data_t> ToPuffinFile(const vector<data_t> &blob, const string &referenced_data_file,
	                                   idx_t cardinality);

public:
	unique_ptr<DeleteFilter> ToFilter() const override;
	void ToSet(set<idx_t> &out) const override;

public:
	unordered_map<int32_t, roaring::Roaring> bitmaps;
};

struct IcebergDeletionVector : public DeleteFilter {
public:
	IcebergDeletionVector(shared_ptr<const IcebergDeletionVectorData> data) : data(data) {
	}

public:
	idx_t Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel) override;

public:
	//! Immutable state of the deletion vector
	shared_ptr<const IcebergDeletionVectorData> data;

	//! Lock to protect the mutable cache state,
	//! since this instance can be shared by multiple threads
	mutex lock;
	//! State shared between Filter calls
	roaring::BulkContext bulk_context;
	optional_ptr<const roaring::Roaring> current_bitmap = nullptr;
	//! High bits of the current bitmap (the key in the map)
	optional<int32_t> current_high;
};

} // namespace duckdb
