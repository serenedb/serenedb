#include "server/execution/command/create_secret.hpp"
#include "server/session/client_context.hpp"
#include "server/database/database.hpp"
#include "server/catalog/secret/manager.hpp"

namespace duckdb {

SourceResultType PhysicalCreateSecret::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                       OperatorSourceInput &input) const {
	auto &client = context.client;
	auto &secret_manager = SecretManager::Get(client);

	secret_manager.CreateSecret(client, create_input);

	chunk.data[0].Append(Value::BOOLEAN(true));

	return SourceResultType::FINISHED;
}

} // namespace duckdb
