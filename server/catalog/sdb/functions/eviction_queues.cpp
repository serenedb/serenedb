#include "server/function/table/listing_function.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/manager.hpp"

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
