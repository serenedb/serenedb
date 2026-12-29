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

#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/vector.hpp"
#include "parquet_types.h"
#include "server/catalog/types/builtin.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/column_writer.hpp"
#include "server/formats/parquet/variant_iterator.hpp"
#include "server/formats/parquet/writer.hpp"
#include "server/formats/parquet/writer/variant.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

static optional_ptr<ColumnWriter> FindChildWriterByName(ColumnWriter& parent,
                                                        const char* name) {
  for (auto& child : parent.ChildWriters()) {
    if (child->Schema().name == name) {
      return *child;
    }
  }
  return nullptr;
}

static void MarkTypedValueShreddingGroupsRequired(ColumnWriter& typed_value);

// Field/element group: mark REQUIRED, then recurse into nested typed_value if
// present
static void MarkShreddedGroupRequired(ColumnWriter& group) {
  D_ASSERT(StructType::IsStruct(group.Type().id()));
  group.MarkRepetitionRequired();
  auto nested_typed_value = FindChildWriterByName(group, "typed_value");
  if (nested_typed_value) {
    MarkTypedValueShreddingGroupsRequired(*nested_typed_value);
  }
}

// Field/element groups under typed_value must be REQUIRED (VariantShredding.md)
static void MarkTypedValueShreddingGroupsRequired(ColumnWriter& typed_value) {
  auto type_id = typed_value.Type().id();
  if (StructType::IsStruct(type_id)) {
    for (auto& field_group : typed_value.ChildWriters()) {
      MarkShreddedGroupRequired(*field_group);
    }
  } else if (type_id == LogicalTypeId::LIST ||
             type_id == LogicalTypeId::ARRAY) {
    D_ASSERT(typed_value.ChildWriters().size() == 1);
    MarkShreddedGroupRequired(*typed_value.ChildWriters()[0]);
  }
}

idx_t VariantColumnWriter::FinalizeSchema(
  std::vector<duckdb_parquet::SchemaElement>& schemas) {
  idx_t schema_idx = schemas.size();

  auto& schema = Schema();
  schema.SetSchemaIndex(schema_idx);

  auto& repetition_type = schema.repetition_type;
  auto& name = schema.name;
  auto& field_id = schema.field_id;

  // Mark shredded field/element groups REQUIRED (reserved Parquet names only)
  auto typed_value = FindChildWriterByName(*this, "typed_value");
  if (typed_value) {
    MarkTypedValueShreddingGroupsRequired(*typed_value);
  }

  // variant group
  duckdb_parquet::SchemaElement top_element;
  top_element.repetition_type = repetition_type;
  top_element.num_children = NumericCast<int32_t>(child_writers.size());
  top_element.logicalType.__isset.VARIANT = true;
  top_element.logicalType.VARIANT.__isset.specification_version = true;
  top_element.logicalType.VARIANT.specification_version = 1;
  top_element.__isset.logicalType = true;
  top_element.__isset.num_children = true;
  top_element.__isset.repetition_type = true;
  top_element.name = writer.KeepString(name);
  if (field_id.IsValid()) {
    top_element.__isset.field_id = true;
    top_element.field_id = NumericCast<int32_t>(field_id.GetIndex());
  }
  schemas.push_back(std::move(top_element));

  idx_t unique_columns = 0;
  for (auto& child_writer : child_writers) {
    unique_columns += child_writer->FinalizeSchema(schemas);
  }
  return unique_columns;
}

LogicalType VariantColumnWriter::TransformTypedValueRecursive(
  const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::STRUCT: {
      //! Wrap all fields of the struct in a struct with 'value' and
      //! 'typed_value' fields
      auto& child_types = StructType::GetChildTypes(type);
      child_list_t<LogicalType> replaced_types;
      for (auto& entry : child_types) {
        child_list_t<LogicalType> child_children;
        child_children.emplace_back("value", LogicalType::BLOB);
        if (entry.second.id() != LogicalTypeId::VARIANT &&
            entry.second.id() != LogicalTypeId::SQLNULL) {
          child_children.emplace_back(
            "typed_value", TransformTypedValueRecursive(entry.second));
        }
        replaced_types.emplace_back(entry.first,
                                    LogicalType::STRUCT(child_children));
      }
      return LogicalType::STRUCT(replaced_types);
    }
    case LogicalTypeId::LIST: {
      auto& child_type = ListType::GetChildType(type);
      child_list_t<LogicalType> replaced_types;
      replaced_types.emplace_back("value", LogicalType::BLOB);
      if (child_type.id() != LogicalTypeId::VARIANT &&
          child_type.id() != LogicalTypeId::SQLNULL) {
        replaced_types.emplace_back("typed_value",
                                    TransformTypedValueRecursive(child_type));
      }
      return LogicalType::LIST(LogicalType::STRUCT(replaced_types));
    }
    case LogicalTypeId::UNION:
    case LogicalTypeId::MAP:
    case LogicalTypeId::VARIANT:
    case LogicalTypeId::ARRAY:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("'", type.ToString(),
                "' can't appear inside a 'typed_value' shredded type!"));
    default:
      return type;
  }
}

static LogicalType GetParquetVariantType(
  optional_ptr<LogicalType> shredding = nullptr) {
  child_list_t<LogicalType> children;
  children.emplace_back("metadata", LogicalType::BLOB);
  children.emplace_back("value", LogicalType::BLOB);
  if (shredding && shredding->id() != LogicalTypeId::VARIANT) {
    children.emplace_back(
      "typed_value",
      VariantColumnWriter::TransformTypedValueRecursive(*shredding));
  }
  return LogicalType::STRUCT(std::move(children))
    .WithOid(irs::pg::kSdbParquetVariant, "PARQUET_VARIANT");
}

static std::unique_ptr<FunctionData> BindTransform(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  if (arguments.empty()) {
    return nullptr;
  }
  auto type = ExpressionBinder::GetExpressionReturnType(*arguments[0]);

  if (arguments.size() == 2) {
    auto& shredding = *arguments[1];
    auto expr_return_type =
      ExpressionBinder::GetExpressionReturnType(shredding);
    expr_return_type = LogicalType::NormalizeType(expr_return_type);
    if (expr_return_type.id() != LogicalTypeId::VARCHAR) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("Optional second argument 'shredding' has to be of type "
                "VARCHAR, i.e: 'STRUCT(my_field BOOLEAN)', found type: '",
                expr_return_type.ToString(), "' instead"));
    }
    auto type_str = input.GetNonNullConstant(1);
    auto shredded_type = input.GetNamedType(StringValue::Get(type_str));
    bound_function.SetReturnType(GetParquetVariantType(shredded_type));
  } else {
    bound_function.SetReturnType(GetParquetVariantType());
  }

  return nullptr;
}

//! The conversion itself lives in core
//! (ParquetVariantConversion::ToParquetVariant), so the arrow.parquet.variant
//! extension type can call it directly without going through the binder.
static void ToParquetVariantFunction(DataChunk& input, ExpressionState& state,
                                     Vector& result) {
  ParquetVariantConversion::ToParquetVariant(input.data[0], input.size(),
                                             result);
}

static void ToParquetVariantWriteFunction(DataChunk& input,
                                          ExpressionState& state,
                                          Vector& result) {
  ToParquetVariantFunction(input, state, result);
  // Preserve SQL NULL at the VARIANT group.
  auto validity = input.data[0].Validity();
  if (validity.CannotHaveNull()) {
    return;
  }
  for (idx_t i = 0; i < input.size(); i++) {
    if (!validity.IsValid(i)) {
      FlatVector::SetNull(result, i, true);
    }
  }
}

ScalarFunction VariantColumnWriter::GetTransformFunction(bool preserve_nulls) {
  auto function =
    preserve_nulls ? ToParquetVariantWriteFunction : ToParquetVariantFunction;
  ScalarFunction transform("variant_to_parquet_variant", {}, LogicalType::ANY,
                           function, BindTransform);
  transform.GetSignature().AddParameter("variant", LogicalType::VARIANT());
  transform.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  // throws for values that are out of range for the parquet variant encoding
  transform.SetFallible();
  return transform;
}

static void VariantBytesToVariantFunction(DataChunk& input,
                                          ExpressionState& state,
                                          Vector& result) {
  ParquetVariantConversion::ConvertBinary(input.data[0], result, input.size());
}

ScalarFunction VariantColumnWriter::GetBytesToVariantFunction() {
  ScalarFunction function("variant_bytes_to_variant", {},
                          LogicalType::VARIANT(),
                          VariantBytesToVariantFunction);
  function.GetSignature().AddParameter("blob", LogicalType::BLOB);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  function.SetFallible();
  return function;
}

}  // namespace duckdb
