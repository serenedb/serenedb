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
#include "iresearch/utils/meta/down_cast.hpp"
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

static Vector ElementsInOrder(Vector& list, idx_t count) {
  auto elements = ListVector::ElementsOf(
    ListVector::GetChild(list), FlatVector::GetData<list_entry_t>(list),
    VectorRows(*FlatVector::IncrementalSelectionVector(),
               FlatVector::Validity(list)),
    0, count);
  elements.Flatten();
  return elements;
}

void ListColumnWriter::Analyze(ColumnWriterState& state_p,
                               ColumnWriterState* parent, Vector& vector,
                               idx_t count) {
  auto& state = downCast<ListColumnWriterState>(state_p);
  // the values that are written, in their order: neither the dictionary nor the
  // statistics may know any other
  auto elements = ElementsInOrder(vector, count);
  GetChildWriter().Analyze(*state.child_state, &state_p, elements,
                           elements.size());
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

  auto elements = ElementsInOrder(vector, count);
  const auto child_length = elements.size();
  PrepareLevels<false>(state, parent, validity, count, child_length,
                       [&](idx_t row) { return list_data[row].length; });

  // The elements of a single list should not span multiple Parquet pages
  // So, we force the entire vector to fit on a single page by setting
  // "vector_can_span_multiple_pages=false"
  GetChildWriter().Prepare(*state.child_state, &state_p, elements, child_length,
                           false);
}

void ListColumnWriter::BeginWrite(ColumnWriterState& state_p) {
  auto& state = downCast<ListColumnWriterState>(state_p);
  GetChildWriter().BeginWrite(*state.child_state);
}

void ListColumnWriter::Write(ColumnWriterState& state_p, Vector& vector,
                             idx_t count) {
  auto& state = downCast<ListColumnWriterState>(state_p);

  auto elements = ElementsInOrder(vector, count);
  GetChildWriter().Write(*state.child_state, elements, elements.size());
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
  const bool is_map = Type().id() == LogicalTypeId::MAP;

  // set up the two schema elements for the list
  // for some reason we only set the converted type in the OPTIONAL element
  // first an OPTIONAL element
  AddSchemaElement(schemas).__set_converted_type(is_map ? ConvertedType::MAP
                                                        : ConvertedType::LIST);

  if (!is_map) {
    auto& repeated_element = schemas.emplace_back();
    repeated_element.__set_repetition_type(FieldRepetitionType::REPEATED);
    repeated_element.__set_num_children(1);
    repeated_element.name = "list";
  } else {
    //! When we're describing a MAP, we skip the dummy "list" element
    //! Instead, the "key_value" struct will be marked as REPEATED
    D_ASSERT(GetChildWriter().Schema().repetition_type ==
             FieldRepetitionType::REPEATED);
  }
  return GetChildWriter().FinalizeSchema(schemas);
}

}  // namespace duckdb
