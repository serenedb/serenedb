#include "iresearch/execution/operator/helper/physical_prepare.hpp"

#include "iresearch/main/client_context.hpp"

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
