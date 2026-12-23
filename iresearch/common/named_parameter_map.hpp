//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/named_parameter_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/common/types.hpp"
namespace duckdb {

using named_parameter_type_map_t = AnyCaseNameMap<LogicalType>;
using named_parameter_map_t = AnyCaseNameMap<Value>;
//! The named arguments of a call, in the order they were passed
using named_argument_map_t = InsertionOrderPreservingMap<Value, Identifier, AnyCaseNameMap<idx_t>>;

} // namespace duckdb
