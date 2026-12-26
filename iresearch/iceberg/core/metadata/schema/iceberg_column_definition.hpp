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

#include <string>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/iceberg/rest_catalog/objects/primitive_type.hpp"
#include "iresearch/iceberg/rest_catalog/objects/primitive_type_value.hpp"
#include "iresearch/iceberg/rest_catalog/objects/struct_field.hpp"
#include "iresearch/iceberg/rest_catalog/objects/type.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"

namespace duckdb {

struct IcebergColumnDefinition {
 public:
  static std::unique_ptr<IcebergColumnDefinition> ParseStructField(
    const rest_api_objects::StructField& field);

 public:
  static LogicalType ParsePrimitiveType(
    const rest_api_objects::PrimitiveType& type);
  static LogicalType ParsePrimitiveTypeString(const std::string& type_str);
  static LogicalType ParseDecimalType(std::string_view type_str);
  static Value ParsePrimitiveValue(
    const LogicalType& type,
    const rest_api_objects::PrimitiveTypeValue& primitive_value,
    std::string_view field_name);
  bool IsIcebergPrimitiveType() const;

  rest_api_objects::StructField ToRESTObject() const;
  MultiFileColumnDefinition GetMultiFileColumnDefinition() const;
  std::unique_ptr<IcebergColumnDefinition> Copy() const;
  bool Equals(const IcebergColumnDefinition& other) const;
  void SetWriteDefault(const Value& default_value, idx_t iceberg_version);
  Value GetWriteDefault() const;

 public:
  void AddChild(std::unique_ptr<IcebergColumnDefinition>&& child);
  void RemoveChild(std::string_view name);
  optional_ptr<const IcebergColumnDefinition> GetChild(
    std::string_view name) const;
  optional_ptr<const IcebergColumnDefinition> GetChild(idx_t index) const;
  const std::vector<std::unique_ptr<IcebergColumnDefinition>>& GetChildren()
    const;
  idx_t GetChildCount() const;
  void RewriteType();

 private:
  Value GetInitialDefault() const;

 public:
  int32_t id;
  std::optional<std::string> doc;
  std::string name;
  LogicalType type;
  std::unique_ptr<Value> initial_default;
  std::unique_ptr<Value> write_default;
  bool required;

 private:
  optional_ptr<IcebergColumnDefinition> parent;
  std::vector<std::unique_ptr<IcebergColumnDefinition>> children;
};

}  // namespace duckdb
