#include "iresearch/execution/operator/helper/physical_prepare.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"

namespace duckdb {

SourceResultType PhysicalPrepare::GetDataInternal(ExecutionContext& context,
                                                  DataChunk&,
                                                  OperatorSourceInput&) const {
  auto& statements = ClientData::Get(context.client).prepared_statements;
  const auto [entry, inserted] = statements.try_emplace(
    name.AsView(), std::make_shared<PreparedStatementEntry>(prepared));
  if (!inserted) {
    ClientContext::ThrowPreparedExists(name.AsView());
  }
  entry->second->from_sql =
    !ClientContext::IsPreparedStatementHandle(entry->first);
  return SourceResultType::FINISHED;
}

}  // namespace duckdb
