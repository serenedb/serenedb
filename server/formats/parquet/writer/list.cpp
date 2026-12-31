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

#include "server/formats/parquet/writer/list.hpp"

#include <stdint.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/column_writer.hpp"
#include "server/formats/parquet/writer.hpp"

namespace duckdb {

using namespace duckdb_parquet;  // NOLINT

using duckdb_parquet::ConvertedType;
using duckdb_parquet::FieldRepetitionType;

std::unique_ptr<ColumnWriterState> ListColumnWriter::InitializeWriteState(
  duckdb_parquet::RowGroup& row_group) {
  auto result = std::make_unique<ListColumnWriterState>(
    Allocator::Get(writer.GetContext()), row_group, row_group.columns.size());
  result->child_state = GetChildWriter().InitializeWriteState(row_group);
  return std::move(result);
}

static idx_t GetConsecutiveChildList(Vector& list, Vector& result, idx_t offset,
                                     idx_t count) {
  // returns a consecutive child list that fully flattens and repeats all
  // required elements
  auto& validity = FlatVector::ValidityMutable(list);
  auto list_entries = FlatVector::GetData<list_entry_t>(list);
  bool is_consecutive = true;
  idx_t total_length = 0;
  for (idx_t c = offset; c < offset + count; c++) {
    if (!validity.RowIsValid(c)) {
      continue;
    }
    if (list_entries[c].offset != total_length) {
      is_consecutive = false;
    }
    total_length += list_entries[c].length;
  }
  if (is_consecutive) {
    // already consecutive - leave it as-is
    return total_length;
  }
  SelectionVector sel(total_length);
  idx_t index = 0;
  for (idx_t c = offset; c < offset + count; c++) {
    if (!validity.RowIsValid(c)) {
      continue;
    }
    for (idx_t k = 0; k < list_entries[c].length; k++) {
      sel.set_index(index++, list_entries[c].offset + k);
    }
  }
  result.Slice(sel, total_length);
  result.Flatten();
  return total_length;
}

void ListColumnWriter::Analyze(ColumnWriterState& state_p,
                               ColumnWriterState* parent, Vector& vector,
                               idx_t count) {
  auto& state = downCast<ListColumnWriterState>(state_p);
  // the values that are written, in their order: neither the dictionary nor the
  // statistics may know any other
  auto& list_child = ListVector::GetChildMutable(vector);
  Vector child_list(Vector::Ref(list_child));
  auto child_length = GetConsecutiveChildList(vector, child_list, 0, count);
  GetChildWriter().Analyze(*state.child_state, &state_p, child_list,
                           child_length);
}

void ListColumnWriter::FinalizeAnalyze(ColumnWriterState& state_p) {
  auto& state = downCast<ListColumnWriterState>(state_p);
  GetChildWriter().FinalizeAnalyze(*state.child_state);
}

void ListColumnWriter::ResizeLevels(ListColumnWriterState& state,
                                    idx_t count) const {
  state.definition_levels.resize(count, PARQUET_DEFINE_VALID);
  state.repetition_levels.resize(count, MaxRepeat() + 1);
  state.is_empty.resize(count, false);
}

void ListColumnWriter::Prepare(ColumnWriterState& state_p,
                               ColumnWriterState* parent, Vector& vector,
                               idx_t count,
                               bool vector_can_span_multiple_pages) {
  auto& state = downCast<ListColumnWriterState>(state_p);

  auto list_data = FlatVector::GetData<list_entry_t>(vector);
  auto& validity = FlatVector::ValidityMutable(vector);

  auto& list_child = ListVector::GetChildMutable(vector);
  Vector child_list(Vector::Ref(list_child));
  auto child_length = GetConsecutiveChildList(vector, child_list, 0, count);

  PrepareLevels<false>(state, parent, validity, count, child_length,
                       [&](idx_t row) { return list_data[row].length; });

  // The elements of a single list should not span multiple Parquet pages
  // So, we force the entire vector to fit on a single page by setting
  // "vector_can_span_multiple_pages=false"
  GetChildWriter().Prepare(*state.child_state, &state_p, child_list,
                           child_length, false);
}

void ListColumnWriter::BeginWrite(ColumnWriterState& state_p) {
  auto& state = downCast<ListColumnWriterState>(state_p);
  GetChildWriter().BeginWrite(*state.child_state);
}

void ListColumnWriter::Write(ColumnWriterState& state_p, Vector& vector,
                             idx_t count) {
  auto& state = downCast<ListColumnWriterState>(state_p);

  auto& list_child = ListVector::GetChildMutable(vector);
  Vector child_list(Vector::Ref(list_child));
  auto child_length = GetConsecutiveChildList(vector, child_list, 0, count);
  GetChildWriter().Write(*state.child_state, child_list, child_length);
}

void ListColumnWriter::PrepareWrite(ColumnWriterState& state_p) {
  auto& state = downCast<ListColumnWriterState>(state_p);
  GetChildWriter().PrepareWrite(*state.child_state);
}

void ListColumnWriter::FinalizeWrite(ColumnWriterState& state_p) {
  auto& state = downCast<ListColumnWriterState>(state_p);
  writer.FlushNestedColumnStats(SchemaIndex(), state.own_null_count,
                                state.num_values);
  GetChildWriter().FinalizeWrite(*state.child_state);
}

ColumnWriter& ListColumnWriter::GetChildWriter() {
  D_ASSERT(child_writers.size() == 1);
  return *child_writers[0];
}

idx_t ListColumnWriter::FinalizeSchema(
  std::vector<duckdb_parquet::SchemaElement>& schemas) {
  idx_t schema_idx = schemas.size();

  auto& schema = column_schema;
  schema.SetSchemaIndex(schema_idx);

  auto null_type = schema.repetition_type;
  auto& name = schema.name;
  auto& field_id = schema.field_id;
  auto& type = schema.type;

  // set up the two schema elements for the list
  // for some reason we only set the converted type in the OPTIONAL element
  // first an OPTIONAL element
  duckdb_parquet::SchemaElement optional_element;
  optional_element.repetition_type = null_type;
  optional_element.num_children = 1;
  optional_element.converted_type = (type.id() == LogicalTypeId::MAP)
                                      ? ConvertedType::MAP
                                      : ConvertedType::LIST;
  optional_element.__isset.num_children = true;
  optional_element.__isset.type = false;
  optional_element.__isset.repetition_type = true;
  optional_element.__isset.converted_type = true;
  optional_element.name = writer.KeepString(name);
  if (field_id.IsValid()) {
    optional_element.__isset.field_id = true;
    optional_element.field_id = NumericCast<int32_t>(field_id.GetIndex());
  }
  schemas.push_back(optional_element);

  if (type.id() != LogicalTypeId::MAP) {
    duckdb_parquet::SchemaElement repeated_element;
    repeated_element.repetition_type = FieldRepetitionType::REPEATED;
    repeated_element.__isset.num_children = true;
    repeated_element.__isset.type = false;
    repeated_element.__isset.repetition_type = true;
    repeated_element.num_children = 1;
    repeated_element.name = "list";
    schemas.push_back(repeated_element);
  } else {
    //! When we're describing a MAP, we skip the dummy "list" element
    //! Instead, the "key_value" struct will be marked as REPEATED
    D_ASSERT(GetChildWriter().Schema().repetition_type ==
             FieldRepetitionType::REPEATED);
  }
  return GetChildWriter().FinalizeSchema(schemas);
}

}  // namespace duckdb
