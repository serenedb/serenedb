//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/bind_helpers.hpp
//
//
//===----------------------------------------------------------------------===//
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
struct OrderByNode;
struct TableFunctionBindInput;
struct TableIndex;
class Binder;
class ClientContext;

void BindTypeNames(TableFunctionBindInput &input);
std::optional<LogicalType> TypeOfOption(ClientContext &context, const Value &value);
Value ConvertVectorToValue(std::vector<Value> set);
void ParseColumnsParameter(ClientContext &context, const Value &value, const std::string &function,
                           std::vector<Identifier> &names, std::vector<LogicalType> &types);
std::vector<idx_t> ParseColumnsOrdered(const std::vector<Value> &set, const std::vector<Identifier> &names,
                                  const Identifier &option_name);
std::vector<idx_t> ParseColumnsOrdered(const Value &value, const std::vector<Identifier> &names, const Identifier &option_name);
std::vector<BoundOrderByNode> ParseOrderByColumns(Binder &binder, const std::vector<Value> &set,
                                             const BoundStatement &bound_statement, const Identifier &option_name);
DUCKDB_API std::vector<BoundOrderByNode> BindOrderByNodes(Binder &binder, TableIndex table_index, const Identifier &alias,
                                                     const std::vector<Identifier> &names, const std::vector<LogicalType> &types,
                                                     std::vector<OrderByNode> &orders);

} // namespace duckdb
