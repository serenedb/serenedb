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

#include <memory>
#include <optional>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/variant/shredding_stats.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/column_writer.hpp"
#include "server/formats/parquet/variant_types.hpp"
#include "server/formats/parquet/writer.hpp"
#include "server/formats/parquet/writer/variant.hpp"

namespace duckdb {
namespace {

struct ShreddedParquetTypes {
  using enum VariantLogicalType;
  static constexpr VariantLogicalType kTypes[] = {BOOL_TRUE,
                                                  INT8,
                                                  INT16,
                                                  INT32,
                                                  INT64,
                                                  FLOAT,
                                                  DOUBLE,
                                                  DECIMAL,
                                                  DATE,
                                                  TIME_MICROS,
                                                  TIMESTAMP_MICROS,
                                                  TIMESTAMP_NANOS,
                                                  TIMESTAMP_MICROS_TZ,
                                                  TIMESTAMP_NANOS_TZ,
                                                  BLOB,
                                                  VARCHAR,
                                                  UUID,
                                                  UINT8,
                                                  UINT16,
                                                  UINT32,
                                                  UINT64,
                                                  UINT128,
                                                  INT128,
                                                  OBJECT,
                                                  ARRAY};

  static LogicalType Primitive(VariantLogicalType type) {
    return irs::ResolveOr<ConvertedParquetVariantTypes>(
      type,
      []<typename STORAGE> -> LogicalType {
        return PrimitiveToLogicalType<typename STORAGE::Type>();
      },
      [&] -> LogicalType { return VariantTypes::ToSQL(type); });
  }

  static LogicalType Typed(LogicalType type, bool) { return type; }

  static std::optional<LogicalType> TooDeep() { return LogicalType::VARIANT(); }
};

}  // namespace

std::unique_ptr<ParquetAnalyzeSchemaState>
VariantColumnWriter::AnalyzeSchemaInit() {
  if (child_writers.size() == 2 && !is_analyzed) {
    return std::make_unique<VariantAnalyzeSchemaState>();
  }
  //! Variant is already shredded explicitly, no need to analyze
  return nullptr;
}

void VariantColumnWriter::AnalyzeSchema(ParquetAnalyzeSchemaState& state,
                                        Vector& input, idx_t count) {
  downCast<VariantAnalyzeSchemaState>(state).stats.Update(input, count);
}

void VariantColumnWriter::AnalyzeSchemaFinalize(
  const ParquetAnalyzeSchemaState& state) {
  const auto shredded_type =
    downCast<VariantAnalyzeSchemaState>(state).stats.BuildType(
      ShreddedParquetTypes{});
  //! Mark as analyzed to prevent re-analysis from modifying child_writers
  //! after InitializeSchemaElements has already locked in the schema
  is_analyzed = true;
  if (!shredded_type) {
    //! Can't shred, keep the original children
    return;
  }
  analyzed_shredding_type = ShreddingType(*shredded_type);
  auto typed_value = TransformTypedValueRecursive(*shredded_type);
  auto& schema = Schema();
  auto& context = writer.GetContext();
  D_ASSERT(child_writers.size() == 2);
  child_writers.pop_back();
  //! Recreate the column writer for 'value' because this is now "optional"
  child_writers.push_back(ColumnWriter::CreateWriterRecursive(
    context, writer, schema_path, LogicalType::BLOB, "value", false, nullptr,
    nullptr, schema.max_repeat, schema.max_define + 1, true));
  child_writers.push_back(ColumnWriter::CreateWriterRecursive(
    context, writer, schema_path, typed_value, "typed_value", false, nullptr,
    nullptr, schema.max_repeat, schema.max_define + 1, true));
}

bool VariantColumnWriter::TryExportPreparedShreddingType(
  ShreddingType& result) const {
  if (analyzed_shredding_type.set) {
    result = analyzed_shredding_type.Copy();
    return true;
  }
  return StructColumnWriter::TryExportPreparedShreddingType(result);
}

}  // namespace duckdb
