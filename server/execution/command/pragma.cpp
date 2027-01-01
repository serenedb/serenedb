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

#include "server/execution/command/pragma.hpp"

namespace duckdb {

SourceResultType PhysicalPragma::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& client = context.client;
  FunctionParameters parameters{info->parameters, info->named_parameters};
  info->function.function(client, parameters);

  return SourceResultType::FINISHED;
}

}  // namespace duckdb
