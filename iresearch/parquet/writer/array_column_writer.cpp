////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/parquet/writer/array_column_writer.hpp"

#include <algorithm>
#include <memory>
#include <vector>

#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/validity_mask.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/parquet/column_writer.hpp"
#include "iresearch/parquet/writer/list_column_writer.hpp"
#include "iresearch/utils/down_cast.hpp"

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

  // write definition levels and repeats
  // the main difference between this and ListColumnWriter::Prepare is that we
  // need to make sure to write out repetition levels and definitions for the
  // child elements of the array even if the array itself is NULL.
  const idx_t vcount =
    parent ? parent->definition_levels.size() - state.parent_index : count;
  idx_t level_index = state.definition_levels.size();
  ResizeLevels(state, level_index + vcount + count * (array_size - 1));
  auto* const definition_levels = state.definition_levels.data();
  auto* const repetition_levels = state.repetition_levels.data();
  idx_t vector_index = 0;
  for (idx_t i = 0; i < vcount; i++) {
    idx_t parent_index = state.parent_index + i;
    if (parent && !parent->is_empty.empty() && parent->is_empty[parent_index]) {
      definition_levels[level_index] = parent->definition_levels[parent_index];
      repetition_levels[level_index] = parent->repetition_levels[parent_index];
      state.is_empty[level_index++] = true;
      continue;
    }
    repetition_levels[level_index] =
      parent && !parent->repetition_levels.empty()
        ? parent->repetition_levels[parent_index]
        : MaxRepeat();
    if (parent &&
        parent->definition_levels[parent_index] != PARQUET_DEFINE_VALID) {
      std::fill_n(definition_levels + level_index, array_size,
                  parent->definition_levels[parent_index]);
    } else {
      state.num_values++;
      if (!validity.RowIsValid(vector_index)) {
        //! Produce a null
        state.own_null_count++;
        std::fill_n(definition_levels + level_index, array_size,
                    MaxDefine() - 1);
      }
    }
    level_index += array_size;
    vector_index++;
  }
  state.parent_index += vcount;
  ResizeLevels(state, level_index);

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
