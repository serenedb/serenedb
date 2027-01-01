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

#include "iresearch/types/variant/shredding_stats.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "server/formats/parquet/shredding.hpp"
#include "server/formats/parquet/writer/struct.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct VariantAnalyzeSchemaState : public ParquetAnalyzeSchemaState {
  static constexpr idx_t kMaxDepth = 32;

  VariantShreddingStats stats{kMaxDepth};
};

class VariantColumnWriter : public StructColumnWriter {
 public:
  VariantColumnWriter(
    ParquetWriter& writer, ParquetColumnSchema&& column_schema,
    std::vector<Identifier> schema_path_p,
    std::vector<std::unique_ptr<ColumnWriter>> child_writers_p, bool auto_shred)
    : StructColumnWriter(writer, std::move(column_schema),
                         std::move(schema_path_p), std::move(child_writers_p)),
      is_analyzed(!auto_shred) {}
  ~VariantColumnWriter() override = default;

 public:
  idx_t FinalizeSchema(
    std::vector<duckdb_parquet::SchemaElement>& schemas) override;
  std::unique_ptr<ParquetAnalyzeSchemaState> AnalyzeSchemaInit() override;
  void AnalyzeSchema(ParquetAnalyzeSchemaState& state, Vector& input,
                     idx_t count) override {
    downCast<VariantAnalyzeSchemaState>(state).stats.Update(input, count);
  }
  void AnalyzeSchemaFinalize(const ParquetAnalyzeSchemaState& state) override;
  bool TryExportPreparedShreddingType(ShreddingType& result) const override;

  bool HasTransform() override { return true; }
  LogicalType TransformedType() const override {
    child_list_t<LogicalType> children;
    children.reserve(child_writers.size());
    for (auto& writer : child_writers) {
      auto& child_name = writer->Schema().name;
      auto& child_type = writer->Schema().type;
      children.emplace_back(child_name, child_type);
    }
    return LogicalType::STRUCT(std::move(children));
  }
  std::unique_ptr<Expression> TransformExpression(
    std::unique_ptr<BoundReferenceExpression> expr) override {
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(std::move(expr));

    BoundScalarFunction bound_func(GetTransformFunction(true));
    bound_func.SetReturnType(TransformedType());

    return std::make_unique<BoundFunctionExpression>(
      std::move(bound_func), std::move(arguments), nullptr);
  }

 public:
  static ScalarFunction GetTransformFunction(bool preserve_nulls = false);
  //! 'variant_bytes_to_variant': decode a binary Variant value (metadata
  //! followed by value) into a VARIANT. The inverse of
  //! 'variant_to_parquet_variant'.
  static ScalarFunction GetBytesToVariantFunction();
  static LogicalType TransformTypedValueRecursive(const LogicalType& type);

 private:
  //! Whether the schema has been analyzed or explicitly specified
  bool is_analyzed = false;
  ShreddingType analyzed_shredding_type;
};

}  // namespace duckdb
