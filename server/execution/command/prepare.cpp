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

#include "server/execution/command/prepare.hpp"

#include "iresearch/runtime/client_context.hpp"

namespace duckdb {

SourceResultType PhysicalPrepare::GetDataInternal(ExecutionContext& context,
                                                  DataChunk&,
                                                  OperatorSourceInput&) const {
  const auto [entry, inserted] = context.client.prepared_statements.try_emplace(
    name.AsView(), std::make_shared<PreparedStatementEntry>(prepared));
  if (!inserted) {
    ClientContext::ThrowPreparedExists(name.AsView());
  }
  entry->second->from_sql =
    !ClientContext::IsPreparedStatementHandle(entry->first);
  return SourceResultType::FINISHED;
}

}  // namespace duckdb
