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

#include "iresearch/iceberg/rest_catalog/objects/type.hpp"
#include "iresearch/common/json_document.hpp"
#include <absl/functional/function_ref.h>
#include <string_view>
#include "iresearch/iceberg/rest_catalog/objects/primitive_type_value.hpp"

namespace duckdb {

class IcebergTypeHelper {
public:
	static rest_api_objects::StructField CreateIcebergRestType(std::string_view name, const LogicalType &type,
	                                                           bool required, const Value &default_value,
	                                                           absl::FunctionRef<idx_t()> get_next_id,
	                                                           idx_t iceberg_version);
	static std::string LogicalTypeToIcebergType(const LogicalType &type);
	//! The lowest format version whose spec allows this type, including any nested types
	static int32_t MinimumFormatVersion(const LogicalType &type);
	static rest_api_objects::PrimitiveTypeValue PrimitiveTypeFromValue(const Value &val);
	static JSONMutableValue PrimitiveTypeValueToJSON(JSONWriter &writer,
	                                                 const rest_api_objects::PrimitiveTypeValue &value);
};

} // namespace duckdb
