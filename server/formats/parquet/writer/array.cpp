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

#include "server/formats/parquet/writer/array.hpp"

#include <algorithm>
#include <memory>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/parquet/column_writer.hpp"
#include "server/formats/parquet/writer/list.hpp"

namespace duckdb {

void ArrayColumnWriter::Analyze(ColumnWriterState& state_p,
                                ColumnWriterState* parent, Vector& vector,
                                idx_t count) {
  auto& state = downCast<ListColumnWriterState>(state_p);
  auto& array_child = ArrayVector::GetChildMutable(vector);
  auto array_size = ArrayType::GetSize(vector.GetType());
  GetChildWriter().Analyze(*state.child_state, &state_p, array_child,
                           array_size * count);
}

void ArrayColumnWriter::Prepare(ColumnWriterState& state_p,
                                ColumnWriterState* parent, Vector& vector,
                                idx_t count,
                                bool vector_can_span_multiple_pages) {
  auto& state = downCast<ListColumnWriterState>(state_p);

  auto array_size = ArrayType::GetSize(vector.GetType());
  auto& validity = FlatVector::ValidityMutable(vector);

  // the main difference between this and ListColumnWriter::Prepare is that we
  // need to make sure to write out repetition levels and definitions for the
  // child elements of the array even if the array itself is NULL.
  PrepareLevels<true>(state, parent, validity, count, count * (array_size - 1),
                      [array_size](idx_t) { return array_size; });

  auto& array_child = ArrayVector::GetChildMutable(vector);
  // The elements of a single array should not span multiple Parquet pages
  // So, we force the entire vector to fit on a single page by setting
  // "vector_can_span_multiple_pages=false"
  GetChildWriter().Prepare(*state.child_state, &state_p, array_child,
                           count * array_size, false);
}

void ArrayColumnWriter::Write(ColumnWriterState& state_p, Vector& vector,
                              idx_t count) {
  auto& state = downCast<ListColumnWriterState>(state_p);
  auto array_size = ArrayType::GetSize(vector.GetType());
  auto& array_child = ArrayVector::GetChildMutable(vector);
  GetChildWriter().Write(*state.child_state, array_child, count * array_size);
}

}  // namespace duckdb
