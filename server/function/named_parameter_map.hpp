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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"

namespace duckdb {

using named_parameter_type_map_t = identifier_map_t<LogicalType>;
using named_parameter_map_t = identifier_map_t<Value>;
using named_argument_map_t = InsertionOrderPreservingMap<Value, Identifier>;

}  // namespace duckdb
