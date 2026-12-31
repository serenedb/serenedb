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

#include <optional>

#include "iresearch/types/logical_type.hpp"

namespace duckdb {

class ClientContext;

class LogicalTypeResolver {
 public:
  explicit LogicalTypeResolver(optional_ptr<ClientContext> context_p,
                               bool is_equality = false)
    : context(context_p), is_equality(is_equality) {}
  virtual ~LogicalTypeResolver() = default;

  virtual bool Operation(const LogicalType& left, const LogicalType& right,
                         LogicalType& result) = 0;

 public:
  optional_ptr<ClientContext> context;
  const bool is_equality;
};

using combine_types_rule_function_t = bool (*)(LogicalTypeResolver& resolver,
                                               const LogicalType& left,
                                               const LogicalType& right,
                                               LogicalType& result);

struct CombineTypesRule {
  bool (*matches)(
    const LogicalType& left,
    const LogicalType& right);  // order-insensitive in (left, right)
  combine_types_rule_function_t function;
};

//! Combines two types by the built-in rules; nothing when none covers them
std::optional<bool> CombineDefaultTypes(LogicalTypeResolver& resolver,
                                        const LogicalType& left,
                                        const LogicalType& right,
                                        LogicalType& result);

}  // namespace duckdb
