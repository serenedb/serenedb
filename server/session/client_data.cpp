#include "iresearch/main/client_data.hpp"
#include "iresearch/common/multi_file/multi_file_list.hpp"

#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/identifier_case_mode.hpp"
#include "iresearch/common/opener_file_system.hpp"
#include "iresearch/common/random_engine.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_file_opener.hpp"
#include "iresearch/main/connection_manager.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/buffer/block_handle.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"

namespace duckdb {

class ClientFileSystem : public OpenerFileSystem {
public:
	explicit ClientFileSystem(ClientContext &context_p) : context(context_p) {
	}

	FileSystem &GetFileSystem() const override {
		auto &config = DBConfig::GetConfig(context);
		return *config.file_system;
	}

	optional_ptr<FileOpener> GetOpener() const override {
		return ClientData::Get(context).file_opener.get();
	}

private:
	ClientContext &context;
};

//! ClientBufferManager wraps the buffer manager to optionally forward the client context.
class ClientBufferManager : public BufferManager {
public:
	explicit ClientBufferManager(ClientContext &context_p, BufferManager &buffer_manager_p)
	    : context(context_p), buffer_manager(buffer_manager_p) {
	}

public:
	std::shared_ptr<BlockHandle> AllocateTemporaryMemory(MemoryTag tag, idx_t block_size, bool can_destroy = true) override {
		auto result = buffer_manager.AllocateTemporaryMemory(tag, block_size, can_destroy);
		// Track allocation based on actual allocated size from the handle
		if (result) {
			TrackMemoryAllocation(result->GetMemory().GetMemoryUsage());
		}
		return result;
	}
	std::shared_ptr<BlockHandle> AllocateMemory(MemoryTag tag, BlockManager *block_manager,
	                                       bool can_destroy = true) override {
		auto result = buffer_manager.AllocateMemory(tag, block_manager, can_destroy);
		// Track allocation based on actual allocated size from the handle
		if (result) {
			TrackMemoryAllocation(result->GetMemory().GetMemoryUsage());
		}
		return result;
	}
	BufferHandle Allocate(MemoryTag tag, idx_t block_size, bool can_destroy = true) override {
		auto result = buffer_manager.Allocate(tag, block_size, can_destroy);
		// Track allocation based on actual allocated size from the handle
		if (result.GetBlockHandle()) {
			TrackMemoryAllocation(result.GetBlockHandle()->GetMemory().GetMemoryUsage());
		}
		return result;
	}
	BufferHandle Allocate(MemoryTag tag, BlockManager *block_manager, bool can_destroy = true) override {
		auto result = buffer_manager.Allocate(tag, block_manager, can_destroy);
		// Track allocation based on actual allocated size from the handle
		if (result.GetBlockHandle()) {
			TrackMemoryAllocation(result.GetBlockHandle()->GetMemory().GetMemoryUsage());
		}
		return result;
	}
	BufferHandle Allocate(QueryContext context, MemoryTag tag, idx_t block_size, bool can_destroy = true) override {
		auto result = buffer_manager.Allocate(context, tag, block_size, can_destroy);
		if (result.GetBlockHandle()) {
			TrackMemoryAllocation(result.GetBlockHandle()->GetMemory().GetMemoryUsage());
		}
		return result;
	}
	BufferHandle Allocate(QueryContext context, MemoryTag tag, BlockManager *block_manager,
	                      bool can_destroy = true) override {
		auto result = buffer_manager.Allocate(context, tag, block_manager, can_destroy);
		if (result.GetBlockHandle()) {
			TrackMemoryAllocation(result.GetBlockHandle()->GetMemory().GetMemoryUsage());
		}
		return result;
	}
	BufferHandle Pin(std::shared_ptr<BlockHandle> &handle) override {
		return Pin(QueryContext(), handle);
	}
	BufferHandle Pin(const QueryContext &context, std::shared_ptr<BlockHandle> &handle) override {
		return buffer_manager.Pin(context, handle);
	}
	void Unpin(BlockMemory &memory) override {
		return buffer_manager.Unpin(memory);
	}

	idx_t GetUsedMemory() const override {
		return buffer_manager.GetUsedMemory();
	}
	idx_t GetMaxMemory() const override {
		return buffer_manager.GetMaxMemory();
	}
	idx_t GetUsedSwap() const override {
		return buffer_manager.GetUsedSwap();
	}
	optional_idx GetMaxSwap() const override {
		return buffer_manager.GetMaxSwap();
	}
	idx_t GetBlockAllocSize() const override {
		return buffer_manager.GetBlockAllocSize();
	}
	idx_t GetBlockSize() const override {
		return buffer_manager.GetBlockSize();
	}
	idx_t GetOperatorMemoryLimit() const override {
		idx_t global_budget = buffer_manager.GetOperatorMemoryLimit();
		const auto &config = ClientConfig::GetConfig(context);
		if (!config.operator_memory_limit.IsValid()) {
			return global_budget;
		}
		return MinValue(global_budget, config.operator_memory_limit.GetIndex());
	}

	std::shared_ptr<BlockHandle> RegisterTransientMemory(const idx_t size, BlockManager &block_manager) override {
		auto result = buffer_manager.RegisterTransientMemory(size, block_manager);
		TrackMemoryAllocation(size);
		return result;
	}
	std::shared_ptr<BlockHandle> RegisterSmallMemory(const idx_t size) override {
		auto result = buffer_manager.RegisterSmallMemory(size);
		TrackMemoryAllocation(size);
		return result;
	}
	std::shared_ptr<BlockHandle> RegisterSmallMemory(MemoryTag tag, const idx_t size) override {
		auto result = buffer_manager.RegisterSmallMemory(tag, size);
		TrackMemoryAllocation(size);
		return result;
	}

	Allocator &GetBufferAllocator() override {
		return buffer_manager.GetBufferAllocator();
	}
	void ReserveMemory(idx_t size) override {
		return buffer_manager.ReserveMemory(size);
	}
	void FreeReservedMemory(idx_t size) override {
		return buffer_manager.FreeReservedMemory(size);
	}
	std::vector<MemoryInformation> GetMemoryUsageInfo() const override {
		return buffer_manager.GetMemoryUsageInfo();
	}
	void SetMemoryLimit(idx_t limit = (idx_t)-1) override {
		return buffer_manager.SetMemoryLimit(limit);
	}
	void SetSwapLimit(optional_idx limit = optional_idx()) override {
		return buffer_manager.SetSwapLimit(limit);
	}
	void SetKeepsCopies(bool keeps) override {
		return buffer_manager.SetKeepsCopies(keeps);
	}
	void SetCopyLimit(idx_t limit) override {
		return buffer_manager.SetCopyLimit(limit);
	}

	BlockManager &GetTemporaryBlockManager() override {
		return buffer_manager.GetTemporaryBlockManager();
	}
	std::vector<TemporaryFileInformation> GetTemporaryFiles() override {
		return buffer_manager.GetTemporaryFiles();
	}
	const std::string &GetTemporaryDirectory() const override {
		return buffer_manager.GetTemporaryDirectory();
	}
	void SetTemporaryDirectory(const std::string &new_dir) override {
		return buffer_manager.SetTemporaryDirectory(new_dir);
	}
	bool HasTemporaryDirectory() const override {
		return buffer_manager.HasTemporaryDirectory();
	}

	std::unique_ptr<FileBuffer> ConstructManagedBuffer(idx_t size, idx_t block_header_size, std::unique_ptr<FileBuffer> &&source,
	                                              FileBufferType type = FileBufferType::MANAGED_BUFFER) override {
		return buffer_manager.ConstructManagedBuffer(size, block_header_size, std::move(source), type);
	}
	BufferPool &GetBufferPool() const override {
		return buffer_manager.GetBufferPool();
	}
	TemporaryMemoryManager &GetTemporaryMemoryManager() override {
		return buffer_manager.GetTemporaryMemoryManager();
	}

	std::shared_ptr<BlockHandle> RegisterUnloadedMemory(idx_t block_size, DestroyBufferUpon destroy_buffer_upon,
	                                               const BlockCopyName &copy_name) override {
		return buffer_manager.RegisterUnloadedMemory(block_size, destroy_buffer_upon, copy_name);
	}
	BufferHandle LoadClaimed(const QueryContext &context, std::shared_ptr<BlockHandle> &handle) override {
		return buffer_manager.LoadClaimed(context, handle);
	}
	BlockLoad PrepareLoad(BlockMemory &memory, idx_t block_size) override {
		return buffer_manager.PrepareLoad(memory, block_size);
	}
	BufferHandle CompleteLoad(BlockMemory &memory, BlockLoad load) override {
		return buffer_manager.CompleteLoad(memory, std::move(load));
	}
	void Discard(BlockMemory &memory) override {
		return buffer_manager.Discard(memory);
	}
	void WriteTemporaryBuffer(QueryContext context, MemoryTag tag, block_id_t block_id, FileBuffer &buffer,
	                          optional_idx used_size) override {
		return buffer_manager.WriteTemporaryBuffer(context, tag, block_id, buffer, used_size);
	}
	bool TryWriteTemporaryCopy(QueryContext context, MemoryTag tag, block_id_t block_id, const BlockCopyName &copy_name,
	                           FileBuffer &buffer) override {
		return buffer_manager.TryWriteTemporaryCopy(context, tag, block_id, copy_name, buffer);
	}
	std::unique_ptr<FileBuffer> ReadTemporaryBuffer(QueryContext context, MemoryTag tag, BlockHandle &block,
	                                           std::unique_ptr<FileBuffer> buffer) override {
		return buffer_manager.ReadTemporaryBuffer(context, tag, block, std::move(buffer));
	}
	void DeleteTemporaryFile(BlockMemory &memory) override {
		return buffer_manager.DeleteTemporaryFile(memory);
	}

private:
	void TrackMemoryAllocation(idx_t size) const {
		if (size > 0) {
			QueryProfiler::Get(context).TrackTotalMemoryAllocated(size);
		}
	}

	ClientContext &context;
	BufferManager &buffer_manager;
};

ClientData::ClientData(ClientContext &context, std::shared_ptr<AttachedDatabase> shared_temporary_objects)
    : temporary_objects(std::move(shared_temporary_objects)),
      catalog_search_path(std::make_unique<CatalogSearchPath>(context)) {
	auto &db = DatabaseInstance::GetDatabase(context);

	default_database = DatabaseManager::Get(db).GetDefaultDatabase();
	if (Settings::Get<PreserveIdentifierCaseSetting>(context) != IdentifierCaseMode::PRESERVE_CASE) {
		prepared_statements = identifier_map_t<std::shared_ptr<PreparedStatementEntry>>(0, IdentifierHashFunction(true),
		                                                                           IdentifierEquality(true));
	}
	profiler = std::make_shared<QueryProfiler>(context);
	random_engine = std::make_unique<RandomEngine>();
	sequence_session = std::make_unique<SequenceSession>();
	file_opener = std::make_unique<ClientContextFileOpener>(context);
	client_file_system = std::make_unique<ClientFileSystem>(context);
	client_buffer_manager = std::make_unique<ClientBufferManager>(context, db.GetBufferManager());

	if (!temporary_objects) {
		temporary_objects = std::make_shared<AttachedDatabase>(db, AttachedDatabaseType::TEMP_DATABASE);
		temporary_objects->oid = DatabaseManager::Get(db).NextOid();
		temporary_objects->Initialize();
	}
}

ClientData::~ClientData() {
	// This needs to be destroyed first because PreparedStatementData holds a PhysicalPlan,
	// and the PhysicalPlan holds objects that might rely on the client file opener/file system/buffer manager
	prepared_statements.clear();
}

ClientData &ClientData::Get(ClientContext &context) {
	return *context.client_data;
}

const ClientData &ClientData::Get(const ClientContext &context) {
	return *context.client_data;
}

QueryContext::QueryContext(ClientContext &context) : context(&context) {
	if (context.client_data) {
		io = &context.client_data->profiler->GetQueryMetrics();
	}
}

RandomEngine &RandomEngine::Get(ClientContext &context) {
	return *ClientData::Get(context).random_engine;
}

FileSystem &FileSystem::GetFileSystem(ClientContext &context) {
	return *ClientData::Get(context).client_file_system;
}

BufferManager &BufferManager::GetBufferManager(ClientContext &context) {
	return *ClientData::Get(context).client_buffer_manager;
}

const BufferManager &BufferManager::GetBufferManager(const ClientContext &context) {
	return *ClientData::Get(context).client_buffer_manager;
}

Allocator &BufferAllocator::Get(ClientContext &context) {
	return BufferManager::GetBufferManager(context).GetBufferAllocator();
}

TemporaryMemoryManager &TemporaryMemoryManager::Get(ClientContext &context) {
	return BufferManager::GetBufferManager(context).GetTemporaryMemoryManager();
}

std::unique_ptr<TemporaryMemoryState> TemporaryMemoryManager::Register(ClientContext &context) {
	return Register(BufferManager::GetBufferManager(context), TaskScheduler::QueryThreads(context),
	                ConnectionManager::Get(context).GetConnectionCount(),
	                Settings::Get<DebugForceExternalSetting>(context));
}

TaskExecutor::TaskExecutor(ClientContext &context, TaskSchedulerType type)
    : scheduler(TaskScheduler::GetScheduler(context)),
      type(type == TaskSchedulerType::ASYNC ? TaskScheduler::QueryAsyncPool(context) : type),
      token(scheduler.CreateProducer(context.GetSchedulerAccount())), context(context) {
}

idx_t TaskScheduler::QueryThreads(ClientContext &context) {
	const auto pool = GetScheduler(context).NumberOfThreads();
	const auto &cap = ClientConfig::GetConfig(context).threads;
	return cap.IsValid() ? MinValue<idx_t>(pool, cap.GetIndex()) : pool;
}

idx_t TaskScheduler::QueryAsyncThreads(ClientContext &context) {
	const auto async_threads = Settings::Get<AsyncThreadsSetting>(context);
	return async_threads < 0 ? GetScheduler(context).NumberOfAsyncThreads() : NumericCast<idx_t>(async_threads);
}

TaskSchedulerType TaskScheduler::QueryAsyncPool(ClientContext &context) {
	return QueryAsyncThreads(context) == 0 ? TaskSchedulerType::REGULAR : TaskSchedulerType::ASYNC;
}

} // namespace duckdb
