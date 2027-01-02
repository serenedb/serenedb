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

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <string>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/column_schema.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb_parquet {

struct RowGroup;
struct SchemaElement;

}  // namespace duckdb_parquet
namespace duckdb {

class MemoryStream;
class ParquetWriter;
class ColumnWriterPageState;
struct ChildFieldIDs;
struct ShreddingType;
class AllocatedData;
class BoundReferenceExpression;
class ClientContext;
class Expression;
class Vector;
struct ValidityMask;

class ColumnWriterState {
 public:
  explicit ColumnWriterState(const Allocator& allocator)
    : definition_levels(allocator),
      repetition_levels(allocator),
      is_empty(allocator) {}
  virtual ~ColumnWriterState() = default;

  irs::ScratchVector<uint16_t> definition_levels;
  irs::TrackedVector<uint16_t> repetition_levels;
  irs::TrackedVector<uint8_t> is_empty;
  idx_t parent_null_count = 0;
  idx_t null_count = 0;
};

class ColumnWriterPageState {
 public:
  virtual ~ColumnWriterPageState() = default;
};

struct ParquetAnalyzeSchemaState {
 public:
  ParquetAnalyzeSchemaState() {}
  virtual ~ParquetAnalyzeSchemaState() = default;
};

class ColumnWriter {
 protected:
  static constexpr uint16_t PARQUET_DEFINE_VALID = UINT16_C(65535);

 public:
  ColumnWriter(ParquetWriter& writer, ParquetColumnSchema&& column_schema,
               std::vector<Identifier> schema_path);
  virtual ~ColumnWriter() = default;

 public:
  const LogicalType& Type() const { return column_schema.type; }
  const ParquetColumnSchema& Schema() const { return column_schema; }
  ParquetColumnSchema& Schema() { return column_schema; }
  idx_t SchemaIndex() const {
    D_ASSERT(column_schema.schema_index.IsValid());
    return column_schema.schema_index.GetIndex();
  }
  idx_t MaxDefine() const { return column_schema.max_define; }
  idx_t MaxRepeat() const { return column_schema.max_repeat; }
  virtual bool HasTransform() {
    for (auto& child_writer : child_writers) {
      if (child_writer->HasTransform()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("ColumnWriter of type '", child_writer->Type().ToString(),
                  "' requires a transform, but is not a root column, this "
                  "isn't supported currently"));
      }
    }
    return false;
  }
  virtual LogicalType TransformedType() const {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Writer does not have a transformed type"));
  }
  virtual std::unique_ptr<Expression> TransformExpression(
    std::unique_ptr<BoundReferenceExpression> expr) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Writer does not have a transform expression"));
  }

  virtual std::unique_ptr<ParquetAnalyzeSchemaState> AnalyzeSchemaInit() {
    return nullptr;
  }

  const std::vector<std::unique_ptr<ColumnWriter>>& ChildWriters() const {
    return child_writers;
  }

  //! Mark this writer (and descendants) as REQUIRED in the Parquet schema
  void MarkRepetitionRequired();

  virtual void AnalyzeSchema(ParquetAnalyzeSchemaState& state, Vector& input,
                             idx_t count) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Writer doesn't require an AnalyzeSchema pass"));
  }

  virtual void AnalyzeSchemaFinalize(const ParquetAnalyzeSchemaState& state) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Writer doesn't require an AnalyzeSchemaFinalize pass"));
  }

  virtual bool TryExportPreparedShreddingType(ShreddingType& result) const;

  virtual idx_t FinalizeSchema(
    std::vector<duckdb_parquet::SchemaElement>& schemas) = 0;

  //! Create the column writer for a specific type recursively
  static std::unique_ptr<ColumnWriter> CreateWriterRecursive(
    ClientContext& context, ParquetWriter& writer,
    std::vector<Identifier> path_in_schema, const LogicalType& type,
    const Identifier& name, bool allow_geometry,
    optional_ptr<const ChildFieldIDs> field_ids,
    optional_ptr<const ShreddingType> shredding_types, idx_t max_repeat = 0,
    idx_t max_define = 1, bool can_have_nulls = true);

  virtual std::unique_ptr<ColumnWriterState> InitializeWriteState(
    duckdb_parquet::RowGroup& row_group) = 0;

  //! indicates whether the write need to analyse the data before preparing it
  virtual bool HasAnalyze() { return false; }

  virtual void Analyze(ColumnWriterState& state, ColumnWriterState* parent,
                       Vector& vector, idx_t count) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Writer does not need analysis"));
  }

  //! Called after all data has been passed to Analyze
  virtual void FinalizeAnalyze(ColumnWriterState& state) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Writer does not need analysis"));
  }

  virtual void Prepare(ColumnWriterState& state, ColumnWriterState* parent,
                       Vector& vector, idx_t count,
                       bool vector_can_span_multiple_pages) = 0;

  virtual void BeginWrite(ColumnWriterState& state) = 0;
  virtual void Write(ColumnWriterState& state, Vector& vector, idx_t count) = 0;
  virtual void PrepareWrite(ColumnWriterState& state) = 0;
  virtual void FinalizeWrite(ColumnWriterState& state) = 0;

 protected:
  void HandleDefineLevels(ColumnWriterState& state, ColumnWriterState* parent,
                          const ValidityMask& validity, const idx_t count,
                          const uint16_t define_value,
                          const uint16_t null_value) const;
  void HandleRepeatLevels(ColumnWriterState& state_p, ColumnWriterState* parent,
                          idx_t count) const;

  void CompressPage(MemoryStream& temp_writer, size_t& compressed_size,
                    data_ptr_t& compressed_data, AllocatedData& compressed_buf);

  void DecrementMaxDefineRecursive();
  duckdb_parquet::SchemaElement& AddSchemaElement(
    std::vector<duckdb_parquet::SchemaElement>& schemas);

 public:
  ParquetWriter& writer;
  //! The parent writer (if this is a nested field)
  optional_ptr<ColumnWriter> parent;
  ParquetColumnSchema column_schema;
  std::vector<Identifier> schema_path;
  bool can_have_nulls;

 protected:
  std::vector<std::unique_ptr<ColumnWriter>> child_writers;
};

}  // namespace duckdb
