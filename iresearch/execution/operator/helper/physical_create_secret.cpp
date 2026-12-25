#include "iresearch/execution/operator/helper/physical_create_secret.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/secret/secret_manager.hpp"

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
