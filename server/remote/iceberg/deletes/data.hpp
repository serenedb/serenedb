////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <roaring/roaring64.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/remote/iceberg/metadata/file_identity.hpp"

namespace duckdb {

enum class IcebergDeleteType : uint8_t {
  POSITIONAL_DELETE,
  DELETION_VECTOR,
};

struct RoaringBitmapFree {
  void operator()(roaring::api::roaring64_bitmap_t* bitmap) const {
    roaring::api::roaring64_bitmap_free(bitmap);
  }
};

struct RoaringIteratorFree {
  void operator()(roaring::api::roaring64_iterator_t* iterator) const {
    roaring::api::roaring64_iterator_free(iterator);
  }
};

using IcebergRowSet =
  std::unique_ptr<roaring::api::roaring64_bitmap_t, RoaringBitmapFree>;
using IcebergRowIterator =
  std::unique_ptr<roaring::api::roaring64_iterator_t, RoaringIteratorFree>;

IcebergRowIterator IterateRows(const roaring::api::roaring64_bitmap_t& rows);

struct IcebergDeleteData
  : public std::enable_shared_from_this<IcebergDeleteData> {
 public:
  explicit IcebergDeleteData(IcebergDeleteType type)
    : type(type), invalid_rows(roaring::api::roaring64_bitmap_create()) {
    if (!invalid_rows) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                      ERR_MSG("Failed to allocate Iceberg delete bitmap",
                              irs::pg::kOutOfMemoryAdvice));
    }
  }
  IcebergDeleteData(IcebergDeleteType type, const IcebergFileIdentity& file)
    : IcebergDeleteData(type) {
    source_files.push_back(file);
  }

 public:
  void AddRow(int64_t row_id) {
    roaring::api::roaring64_bitmap_add_bulk(invalid_rows.get(), &insert_context,
                                            static_cast<uint64_t>(row_id));
  }
  void MergeRows(const IcebergDeleteData& other) {
    roaring::api::roaring64_bitmap_or_inplace(invalid_rows.get(),
                                              other.invalid_rows.get());
    // A union can replace containers referenced by the insertion context.
    insert_context = {};
  }
  idx_t RowCount() const {
    return roaring::api::roaring64_bitmap_get_cardinality(invalid_rows.get());
  }
  std::unique_ptr<DeleteFilter> ToFilter() const;

 public:
  IcebergDeleteType type;
  //! Original file identities retained for invalidation when replacing a
  //! deletion vector.
  irs::TrackedVector<IcebergFileIdentity> source_files;
  //! Compressed positions retaining all 64 bits of each row ID.
  IcebergRowSet invalid_rows;

 private:
  //! Reuse the container lookup across adjacent positions while loading
  //! deletes.
  roaring::api::roaring64_bulk_context_t insert_context{};
};

struct IcebergDeleteFilter : public DeleteFilter {
 public:
  IcebergDeleteFilter(std::shared_ptr<const IcebergDeleteData> data)
    : data(std::move(data)) {}

 public:
  idx_t Filter(row_t start_row_index, idx_t count,
               SelectionVector& result_sel) override;

 public:
  //! Immutable state of the deleted rows
  std::shared_ptr<const IcebergDeleteData> data;
};

}  // namespace duckdb
