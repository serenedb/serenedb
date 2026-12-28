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
#include <span>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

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
std::vector<idx_t> ParseColumnsOrdered(std::span<const Value> set,
                                       std::span<const Identifier> names,
                                       const Identifier& option_name);
std::vector<idx_t> ParseColumnsOrdered(const Value& value,
                                       std::span<const Identifier> names,
                                       const Identifier& option_name);
std::vector<BoundOrderByNode> ParseOrderByColumns(
  Binder& binder, std::span<const Value> set,
  const BoundStatement& bound_statement);

}  // namespace duckdb
