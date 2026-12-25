#include "iresearch/execution/operator/helper/physical_prepare.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"

namespace duckdb {

SourceResultType PhysicalPrepare::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                  OperatorSourceInput &input) const {
	auto &statements = ClientData::Get(context.client).prepared_statements;
	const auto identifier = name.AsView();
	const auto [entry, inserted] = statements.try_emplace(identifier, std::make_shared<PreparedStatementEntry>(prepared));
	if (!inserted) {
		throw CatalogException::DuplicatePreparedStatement(Identifier{identifier});
	}
	entry->second->from_sql = !ClientContext::IsPreparedStatementHandle(entry->first);

	return SourceResultType::FINISHED;
}

} // namespace duckdb
