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

#include "server/parser/statement/call.hpp"

#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCallStatement(
  PEGTransformer& transformer,
  std::unique_ptr<ParsedExpression> table_function_call) {
  auto result = std::make_unique<CallStatement>();
  result->function = std::move(table_function_call);
  return std::move(result);
}

}  // namespace duckdb
