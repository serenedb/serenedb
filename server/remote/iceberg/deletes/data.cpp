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

#include "server/remote/iceberg/deletes/data.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

IcebergRowIterator IterateRows(const roaring::api::roaring64_bitmap_t& rows) {
  IcebergRowIterator iterator(roaring::api::roaring64_iterator_create(&rows));
  if (!iterator) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                    ERR_MSG("Failed to allocate Iceberg delete iterator",
                            irs::pg::kOutOfMemoryAdvice));
  }
  return iterator;
}

std::unique_ptr<DeleteFilter> IcebergDeleteData::ToFilter() const {
  return std::make_unique<IcebergDeleteFilter>(shared_from_this());
}

idx_t IcebergDeleteFilter::Filter(row_t start_row_index, idx_t count,
                                  SelectionVector& result_sel) {
  if (count == 0) {
    return 0;
  }
  D_ASSERT(count <= STANDARD_VECTOR_SIZE);
  result_sel.Initialize(count);
  const auto start = static_cast<uint64_t>(start_row_index);
  // Seek independently for each range: filters can be consumed out of order or
  // concurrently, while the shared bitmap remains immutable.
  using namespace roaring::api;
  auto deleted = IterateRows(*data->invalid_rows);
  roaring64_iterator_move_equalorlarger(deleted.get(), start);
  bool is_deleted[STANDARD_VECTOR_SIZE] = {false};
  constexpr idx_t BATCH_SIZE = 256;
  uint64_t positions[BATCH_SIZE];
  while (roaring64_iterator_has_value(deleted.get()) &&
         roaring64_iterator_value(deleted.get()) - start < count) {
    const auto read =
      roaring64_iterator_read(deleted.get(), positions, BATCH_SIZE);
    for (idx_t i = 0; i < read && positions[i] - start < count; ++i) {
      is_deleted[positions[i] - start] = true;
    }
  }
  idx_t selection_idx = 0;
  for (idx_t i = 0; i < count; ++i) {
    result_sel.set_index(selection_idx, i);
    selection_idx += !is_deleted[i];
  }
  return selection_idx;
}

}  // namespace duckdb
