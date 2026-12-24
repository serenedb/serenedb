#pragma once

#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/iceberg/core/deletes/iceberg_delete_data.hpp"
#include <roaring/roaring.hh>
#include <absl/synchronization/mutex.h>

namespace duckdb {

struct IcebergPuffinFile {
	std::string bytes;
	int64_t blob_offset;
	int64_t blob_size;
};

struct IcebergDeletionVectorData : public std::enable_shared_from_this<IcebergDeletionVectorData>, IcebergDeleteData {
public:
	IcebergDeletionVectorData(const IcebergFileIdentity &file)
	    : IcebergDeleteData(IcebergDeleteType::DELETION_VECTOR, file) {
	}
	virtual ~IcebergDeletionVectorData() override {
	}

public:
	static std::shared_ptr<IcebergDeletionVectorData> FromBlob(const IcebergFileIdentity &file, const_data_ptr_t blob_start,
	                                                      idx_t blob_length);
	static IcebergPuffinFile ToPuffinFile(const roaring::api::roaring64_bitmap_t &rows,
	                                      const std::string &referenced_data_file);

public:
	std::unique_ptr<DeleteFilter> ToFilter() const override;
	void AddTo(roaring::api::roaring64_bitmap_t &rows) const final;

public:
	irs::containers::NodeHashMap<int32_t, roaring::Roaring> bitmaps;
};

struct IcebergDeletionVector : public DeleteFilter {
public:
	IcebergDeletionVector(std::shared_ptr<const IcebergDeletionVectorData> data) : data(data) {
	}

public:
	idx_t Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel) override;

public:
	//! Immutable state of the deletion vector
	std::shared_ptr<const IcebergDeletionVectorData> data;

	//! Lock to protect the mutable cache state,
	//! since this instance can be shared by multiple threads
	absl::Mutex lock;
	//! State shared between Filter calls
	roaring::BulkContext bulk_context;
	optional_ptr<const roaring::Roaring> current_bitmap = nullptr;
	//! High bits of the current bitmap (the key in the map)
	std::optional<int32_t> current_high;
};

} // namespace duckdb
