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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/parquet/column_writer.hpp"

namespace duckdb {

class ListColumnWriterState : public ColumnWriterState {
 public:
  ListColumnWriterState(const Allocator& allocator,
                        duckdb_parquet::RowGroup& row_group, idx_t col_idx)
    : ColumnWriterState(allocator), row_group(row_group), col_idx(col_idx) {}
  ~ListColumnWriterState() override = default;

  duckdb_parquet::RowGroup& row_group;
  idx_t col_idx;
  std::unique_ptr<ColumnWriterState> child_state;
  idx_t parent_index = 0;
  //! Null containers, excluding absent parents and empty containers
  idx_t own_null_count = 0;
  //! Containers with a present parent, including null and empty containers
  idx_t num_values = 0;
};

class ListColumnWriter : public ColumnWriter {
 public:
  ListColumnWriter(ParquetWriter& writer, ParquetColumnSchema&& column_schema,
                   std::vector<Identifier> schema_path_p,
                   std::unique_ptr<ColumnWriter> child_writer_p)
    : ColumnWriter(writer, std::move(column_schema), std::move(schema_path_p)) {
    child_writers.push_back(std::move(child_writer_p));
  }
  ~ListColumnWriter() override = default;

 public:
  std::unique_ptr<ColumnWriterState> InitializeWriteState(
    duckdb_parquet::RowGroup& row_group) override;
  bool HasAnalyze() override { return GetChildWriter().HasAnalyze(); }
  void Analyze(ColumnWriterState& state, ColumnWriterState* parent,
               Vector& vector, idx_t count) override;
  void FinalizeAnalyze(ColumnWriterState& state) override;
  void Prepare(ColumnWriterState& state, ColumnWriterState* parent,
               Vector& vector, idx_t count,
               bool vector_can_span_multiple_pages) override;

  void BeginWrite(ColumnWriterState& state) override;
  void Write(ColumnWriterState& state, Vector& vector, idx_t count) override;
  void PrepareWrite(ColumnWriterState& state) override;
  void FinalizeWrite(ColumnWriterState& state) override;
  idx_t FinalizeSchema(
    std::vector<duckdb_parquet::SchemaElement>& schemas) override;

 protected:
  ColumnWriter& GetChildWriter();
  void ResizeLevels(ListColumnWriterState& state, idx_t count) const;

  template<bool NULLS_HAVE_CHILDREN, typename LENGTH>
  void PrepareLevels(ListColumnWriterState& state, ColumnWriterState* parent,
                     const ValidityMask& validity, idx_t count,
                     idx_t child_levels, LENGTH&& length_of) const {
    const idx_t vcount =
      parent ? parent->definition_levels.size() - state.parent_index : count;
    idx_t level_index = state.definition_levels.size();
    ResizeLevels(state, level_index + vcount + child_levels);
    auto* const definition_levels = state.definition_levels.data();
    auto* const repetition_levels = state.repetition_levels.data();
    auto* const is_empty = state.is_empty.data();
    idx_t vector_index = 0;
    const auto write_undefined = [&](auto level) {
      if constexpr (NULLS_HAVE_CHILDREN) {
        const idx_t length = length_of(vector_index);
        std::fill_n(definition_levels + level_index, length, level);
        level_index += length;
      } else {
        definition_levels[level_index] = level;
        is_empty[level_index++] = true;
      }
    };
    for (idx_t i = 0; i < vcount; i++) {
      const idx_t parent_index = state.parent_index + i;
      if (parent && !parent->is_empty.empty() &&
          parent->is_empty[parent_index]) {
        definition_levels[level_index] =
          parent->definition_levels[parent_index];
        repetition_levels[level_index] =
          parent->repetition_levels[parent_index];
        is_empty[level_index++] = true;
        continue;
      }
      repetition_levels[level_index] =
        parent && !parent->repetition_levels.empty()
          ? parent->repetition_levels[parent_index]
          : MaxRepeat();
      if (parent &&
          parent->definition_levels[parent_index] != PARQUET_DEFINE_VALID) {
        write_undefined(parent->definition_levels[parent_index]);
      } else if (validity.RowIsValid(vector_index)) {
        state.num_values++;
        const idx_t length = length_of(vector_index);
        if (length == 0) {
          definition_levels[level_index] = MaxDefine();
          is_empty[level_index++] = true;
        }
        level_index += length;
      } else {
        if (!can_have_nulls) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
            ERR_MSG("Parquet writer: a REQUIRED column (a map key, or a field "
                    "FIELD_IDS marks as not nullable) is not allowed to "
                    "contain NULL values"));
        }
        state.own_null_count++;
        state.num_values++;
        write_undefined(MaxDefine() - 1);
      }
      vector_index++;
    }
    state.parent_index += vcount;
    ResizeLevels(state, level_index);
  }
};

}  // namespace duckdb
