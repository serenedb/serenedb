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
  static std::unique_ptr<IcebergColumnDefinition> Create(
    std::string_view name, const LogicalType& type, bool required,
    const Value& default_value, absl::FunctionRef<idx_t()> next_id,
    idx_t iceberg_version, IcebergProperties& properties);

 public:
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
  Value GetWriteDefault() const { return GetDefault(true); }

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
  Value GetDefault(bool for_write) const;

 public:
  int32_t id;
  bool required;
  std::optional<std::string> doc;
  std::string name;
  LogicalType type;
  //! What the table calls the type of a column without fields: several names
  //! can stand for one type
  std::string type_name;
  std::unique_ptr<Value> initial_default;
  std::unique_ptr<Value> write_default;

 private:
  optional_ptr<IcebergColumnDefinition> parent;
  std::vector<std::unique_ptr<IcebergColumnDefinition>> children;
};

}  // namespace duckdb
