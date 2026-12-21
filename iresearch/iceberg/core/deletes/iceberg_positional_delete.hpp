#pragma once

#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/iceberg/core/deletes/iceberg_delete_data.hpp"
#include <roaring/roaring64.h>

namespace duckdb {

struct RoaringBitmapFree {
	void operator()(roaring::api::roaring64_bitmap_t *bitmap) const {
		roaring::api::roaring64_bitmap_free(bitmap);
	}
};

struct IcebergPositionalDeleteData : public std::enable_shared_from_this<IcebergPositionalDeleteData>, IcebergDeleteData {
public:
	IcebergPositionalDeleteData(const IcebergFileIdentity &file)
	    : IcebergDeleteData(IcebergDeleteType::POSITIONAL_DELETE, file),
	      invalid_rows(roaring::api::roaring64_bitmap_create()) {
		if (!invalid_rows) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
			                ERR_MSG("Failed to allocate Iceberg positional delete bitmap"),
			                ERR_HINT(OUT_OF_MEMORY_HINT));
		}
	}
	virtual ~IcebergPositionalDeleteData() override {
	}

public:
	void AddRow(int64_t row_id) {
		roaring::api::roaring64_bitmap_add_bulk(invalid_rows.get(), &insert_context, static_cast<uint64_t>(row_id));
	}
	void MergeRows(const IcebergPositionalDeleteData &other) {
		roaring::api::roaring64_bitmap_or_inplace(invalid_rows.get(), other.invalid_rows.get());
		// A union can replace containers referenced by the insertion context.
		insert_context = {};
	}
	std::unique_ptr<DeleteFilter> ToFilter() const override;
	void ToSet(std::set<idx_t> &out) const override;

public:
	//! Compressed positions retaining all 64 bits of each row ID.
	std::unique_ptr<roaring::api::roaring64_bitmap_t, RoaringBitmapFree> invalid_rows;

private:
	//! Reuse the container lookup across adjacent positions while loading deletes.
	roaring::api::roaring64_bulk_context_t insert_context {};
};

struct IcebergPositionalDeleteFilter : public DeleteFilter {
public:
	IcebergPositionalDeleteFilter(std::shared_ptr<const IcebergPositionalDeleteData> data) : data(data) {
	}

public:
	idx_t Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel) override;

public:
	//! Immutable state of the positional delete
	std::shared_ptr<const IcebergPositionalDeleteData> data;
};

} // namespace duckdb
