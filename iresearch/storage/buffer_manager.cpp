#include "iresearch/storage/buffer_manager.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/async_result.hpp"

namespace duckdb {

// Forward declaration.
class BlockManager;

// Static functions.

BufferManager &BufferManager::GetBufferManager(DatabaseInstance &db) {
	return db.GetBufferManager();
}

BufferManager &BufferManager::GetBufferManager(ClientContext &context) {
	auto &client_data = ClientData::Get(context);
	return *client_data.client_buffer_manager;
}

const BufferManager &BufferManager::GetBufferManager(const ClientContext &context) {
	auto &client_data = ClientData::Get(context);
	return *client_data.client_buffer_manager;
}

idx_t BufferManager::GetAllocSize(const idx_t alloc_size) {
	return AlignValue<idx_t, Storage::SECTOR_SIZE>(alloc_size);
}

// Virtual functions.

std::shared_ptr<BlockHandle> BufferManager::RegisterTransientMemory(const idx_t size, BlockManager &block_manager) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager can not create 'transient-memory' blocks"));
}

std::shared_ptr<BlockHandle> BufferManager::RegisterSmallMemory(const idx_t size) {
	return RegisterSmallMemory(MemoryTag::BASE_TABLE, size);
}

std::shared_ptr<BlockHandle> BufferManager::RegisterSmallMemory(MemoryTag tag, const idx_t size) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager can not create 'small-memory' blocks"));
}

Allocator &BufferManager::GetBufferAllocator() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager does not have an Allocator"));
}

void BufferManager::ReserveMemory(idx_t size) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager can not reserve memory"));
}

void BufferManager::FreeReservedMemory(idx_t size) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager can not free reserved memory"));
}

void BufferManager::SetMemoryLimit(idx_t limit) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager can not set a memory limit"));
}

void BufferManager::SetSwapLimit(optional_idx limit) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager can not set a swap limit"));
}

std::vector<TemporaryFileInformation> BufferManager::GetTemporaryFiles() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager does not allow temporary files"));
}

const std::string &BufferManager::GetTemporaryDirectory() const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("This type of BufferManager does not allow a temporary directory"));
}

void BufferManager::SetTemporaryDirectory(const std::string &new_dir) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager can not set a temporary directory"));
}

bool BufferManager::HasTemporaryDirectory() const {
	return false;
}

std::unique_ptr<FileBuffer> BufferManager::ConstructManagedBuffer(idx_t size, idx_t block_header_size,
                                                             std::unique_ptr<FileBuffer> &&, FileBufferType type) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager can not construct managed buffers"));
}

BufferPool &BufferManager::GetBufferPool() const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager does not have a buffer pool"));
}

TemporaryMemoryManager &BufferManager::GetTemporaryMemoryManager() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager does not have a TemporaryMemoryManager"));
}

BufferHandle BufferManager::Allocate(QueryContext context, MemoryTag tag, idx_t block_size, bool can_destroy) {
	return Allocate(tag, block_size, can_destroy);
}

BufferHandle BufferManager::Allocate(QueryContext context, MemoryTag tag, BlockManager *block_manager,
                                     bool can_destroy) {
	return Allocate(tag, block_manager, can_destroy);
}

std::vector<std::unique_ptr<AsyncTask>> BufferManager::CreatePrefetchTasks(QueryContext context,
                                                                 std::vector<std::shared_ptr<BlockHandle>> &handles) {
	Prefetch(context, handles);
	return std::vector<std::unique_ptr<AsyncTask>>();
}

void BufferManager::WriteTemporaryBuffer(QueryContext context, MemoryTag tag, block_id_t block_id, FileBuffer &buffer,
                                         optional_idx used_size) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager does not support 'WriteTemporaryBuffer"));
}

std::unique_ptr<FileBuffer> BufferManager::ReadTemporaryBuffer(QueryContext context, MemoryTag tag, BlockHandle &block,
                                                          std::unique_ptr<FileBuffer> buffer) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager does not support 'ReadTemporaryBuffer"));
}

void BufferManager::DeleteTemporaryFile(BlockMemory &memory) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This type of BufferManager does not support 'DeleteTemporaryFile"));
}

} // namespace duckdb
