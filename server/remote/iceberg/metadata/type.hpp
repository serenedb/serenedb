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

#include <absl/functional/function_ref.h>

#include <string>
#include <string_view>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/json/document.hpp"
#include "server/remote/iceberg/rest/primitive_type_value.hpp"
#include "server/remote/iceberg/rest/type.hpp"

namespace duckdb {

using IcebergProperties =
  irs::containers::FlatHashMap<std::string, std::string>;

class IcebergTypeHelper {
 public:
  //! What stands before the name of the table property that defines a
  //! coordinate system
  static constexpr std::string_view kDefinedBy = "projjson:";

  static rest_api_objects::StructField CreateIcebergRestType(
    std::string_view name, const LogicalType& type, bool required,
    const Value& default_value, absl::FunctionRef<idx_t()> get_next_id,
    idx_t iceberg_version, IcebergProperties& properties);
  static std::string LogicalTypeToIcebergType(const LogicalType& type);
  //! The lowest format version whose spec allows this type, including any
  //! nested types
  static int32_t MinimumFormatVersion(const LogicalType& type);
  static rest_api_objects::PrimitiveTypeValue PrimitiveTypeFromValue(
    const Value& val);
  static JSONMutableValue PrimitiveTypeValueToJSON(
    JSONWriter& writer, const rest_api_objects::PrimitiveTypeValue& value);
};

}  // namespace duckdb
