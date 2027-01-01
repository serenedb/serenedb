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

#include "server/parser/result_modifier.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::string OrderByNode::ToString() const {
  return absl::StrCat(expression->ToString(), OrderSuffix(type),
                      OrderSuffix(null_order));
}

}  // namespace duckdb
