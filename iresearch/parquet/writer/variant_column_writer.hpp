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

#pragma once

#include "iresearch/common/types/variant.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/function/scalar/variant_utils.hpp"
#include "iresearch/parquet/parquet_shredding.hpp"
#include "iresearch/parquet/writer/struct_column_writer.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

using variant_type_map =
  std::array<idx_t, static_cast<uint8_t>(VariantLogicalType::ENUM_SIZE)>;

struct ObjectAnalyzeData;
struct ArrayAnalyzeData;

struct VariantAnalyzeData {
 public:
  VariantAnalyzeData();
  ~VariantAnalyzeData();

 public:
  //! Map for every value what type it is
  variant_type_map type_map = {};
  uint32_t decimal_width;
  uint32_t decimal_scale;
  bool decimal_consistent = false;
  idx_t total_count = 0;

  //! Map for every decimal value what physical type it has
  std::unique_ptr<ObjectAnalyzeData> object_data;
  std::unique_ptr<ArrayAnalyzeData> array_data;
};

struct ObjectAnalyzeData {
 public:
  ObjectAnalyzeData() {}

 public:
  irs::containers::NodeHashMap<std::string, VariantAnalyzeData> fields;
};

struct ArrayAnalyzeData {
 public:
  ArrayAnalyzeData() {}

 public:
  VariantAnalyzeData child;
};

struct VariantAnalyzeSchemaState : public ParquetAnalyzeSchemaState {
 public:
  VariantAnalyzeSchemaState() {}
  ~VariantAnalyzeSchemaState() override = default;

 public:
  VariantAnalyzeData analyze_data;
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
                     idx_t count) override;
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
    arguments.push_back(irs::utils::downCast<Expression>(std::move(expr)));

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
