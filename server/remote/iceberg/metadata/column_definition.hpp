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

#include <string>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/remote/iceberg/metadata/type.hpp"
#include "server/remote/iceberg/rest/primitive_type.hpp"
#include "server/remote/iceberg/rest/primitive_type_value.hpp"
#include "server/remote/iceberg/rest/struct_field.hpp"
#include "server/remote/iceberg/rest/type.hpp"

namespace duckdb {

struct IcebergColumnDefinition {
 public:
  static std::unique_ptr<IcebergColumnDefinition> ParseStructField(
    const rest_api_objects::StructField& field,
    const IcebergProperties& properties);

 public:
  static LogicalType ParsePrimitiveType(
    const rest_api_objects::PrimitiveType& type,
    const IcebergProperties& properties);
  static LogicalType ParseDecimalType(std::string_view type_str);
  static Value ParsePrimitiveValue(
    const LogicalType& type,
    const rest_api_objects::PrimitiveTypeValue& primitive_value,
    std::string_view field_name);

  rest_api_objects::StructField ToRESTObject() const;
  MultiFileColumnDefinition GetMultiFileColumnDefinition() const;
  Value GetFieldIds(bool with_nullability) const;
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
    const {
    return children;
  }
  idx_t GetChildCount() const { return children.size(); }
  void RewriteType();

 private:
  Value GetInitialDefault() const;

 public:
  int32_t id;
  bool required;
  std::optional<std::string> doc;
  std::string name;
  LogicalType type;
  //! How the table names the type of a geometry or geography column: other
  //! names can stand for the same coordinate system or edges
  std::string geo_type;
  std::unique_ptr<Value> initial_default;
  std::unique_ptr<Value> write_default;

 private:
  optional_ptr<IcebergColumnDefinition> parent;
  std::vector<std::unique_ptr<IcebergColumnDefinition>> children;
};

}  // namespace duckdb
