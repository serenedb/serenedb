#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {

struct DuckDBEvictionQueuesData : public GlobalTableFunctionState {
	DuckDBEvictionQueuesData() : offset(0) {
	}

	std::vector<EvictionQueueInformation> entries;
	idx_t offset;
};

static std::unique_ptr<FunctionData> DuckDBEvictionQueuesBind(ClientContext &context, TableFunctionBindInput &input,
                                                         std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("queue_index");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("queue_type");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("approximate_size");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("total_insertions");
	return_types.emplace_back(LogicalType::BIGINT);

	return nullptr;
}

std::unique_ptr<GlobalTableFunctionState> DuckDBEvictionQueuesInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = std::make_unique<DuckDBEvictionQueuesData>();
	result->entries = BufferManager::GetBufferManager(context).GetBufferPool().GetEvictionQueueInfo();
	return std::move(result);
}

void DuckDBEvictionQueuesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBEvictionQueuesData>();
	if (data.offset >= data.entries.size()) {
		return;
	}
	idx_t count = 0;

	// queue_index, BIGINT
	auto &queue_index = output.data[0];
	// queue_type, VARCHAR
	auto &queue_type = output.data[1];
	// approximate_size, BIGINT
	auto &approximate_size = output.data[2];
	// total_insertions, BIGINT
	auto &total_insertions = output.data[3];

	while (data.offset < data.entries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = data.entries[data.offset++];
		queue_index.Append(Value::BIGINT(UnsafeNumericCast<int64_t>(entry.queue_index)));
		queue_type.Append(Value(entry.queue_type));
		approximate_size.Append(Value::BIGINT(UnsafeNumericCast<int64_t>(entry.approximate_size)));
		total_insertions.Append(Value::BIGINT(UnsafeNumericCast<int64_t>(entry.total_insertions)));
		count++;
	}
}

void DuckDBEvictionQueuesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(TableFunction(set.SystemObjectName("eviction_queues"), {}, DuckDBEvictionQueuesFunction,
	                              DuckDBEvictionQueuesBind, DuckDBEvictionQueuesInit));
}

} // namespace duckdb
