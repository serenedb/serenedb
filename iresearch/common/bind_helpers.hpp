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

#include <optional>
#include <vector>

#include "iresearch/common/common.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"

namespace duckdb {

class Value;
struct BoundOrderByNode;
struct BoundStatement;
struct TableFunctionBindInput;
class Binder;
class ClientContext;

void BindTypeNames(TableFunctionBindInput& input);
std::optional<LogicalType> TypeOfOption(ClientContext& context,
                                        const Value& value);
Value ConvertVectorToValue(std::vector<Value> set);
void ParseColumnsParameter(ClientContext& context, const Value& value,
                           const std::string& function,
                           std::vector<Identifier>& names,
                           std::vector<LogicalType>& types);
std::vector<idx_t> ParseColumnsOrdered(const std::vector<Value>& set,
                                       const std::vector<Identifier>& names,
                                       const Identifier& option_name);
std::vector<idx_t> ParseColumnsOrdered(const Value& value,
                                       const std::vector<Identifier>& names,
                                       const Identifier& option_name);
std::vector<BoundOrderByNode> ParseOrderByColumns(
  Binder& binder, const std::vector<Value>& set,
  const BoundStatement& bound_statement);

}  // namespace duckdb
