#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {
namespace {

constexpr std::tuple EVICTION_QUEUE_COLUMNS {
    Col {"queue_index", &EvictionQueueInformation::queue_index},
    Col {"queue_type", &EvictionQueueInformation::queue_type},
    Col {"approximate_size", &EvictionQueueInformation::approximate_size},
    Col {"total_insertions", &EvictionQueueInformation::total_insertions},
};

ListedRows<EvictionQueueInformation> ListEvictionQueues(ClientContext &context, TableFunctionInitInput &) {
	return BufferManager::GetBufferManager(context).GetBufferPool().GetEvictionQueueInfo();
}

} // namespace

void DuckDBEvictionQueuesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<EVICTION_QUEUE_COLUMNS, ListEvictionQueues>("sdb_eviction_queues"));
}

} // namespace duckdb
