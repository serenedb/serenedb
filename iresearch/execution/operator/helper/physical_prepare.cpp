#include "iresearch/execution/operator/helper/physical_prepare.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"

namespace duckdb {

SourceResultType PhysicalPrepare::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                  OperatorSourceInput &input) const {
	auto &client = context.client;

	// store the prepared statement in the context
	const std::string_view identifier(name.data(), name.size());
	auto entry = std::make_shared<PreparedStatementEntry>(prepared);
	entry->from_sql = !ClientContext::IsPreparedStatementHandle(Identifier(identifier));
	if (!ClientData::Get(client).prepared_statements.try_emplace(identifier, std::move(entry)).second) {
		throw CatalogException::DuplicatePreparedStatement(Identifier(identifier));
	}

	return SourceResultType::FINISHED;
}

} // namespace duckdb
