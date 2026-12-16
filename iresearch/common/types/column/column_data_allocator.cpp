#include "iresearch/common/types/column/column_data_allocator.hpp"

#include "iresearch/main/client_context.hpp"

#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/types/column/column_data_collection_segment.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/result_set_manager.hpp"
#include "iresearch/storage/buffer/block_handle.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/buffer_manager.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

ColumnDataAllocator::ColumnDataAllocator(Allocator &allocator) : type(ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
	alloc.allocator = &allocator;
}

ColumnDataAllocator::ColumnDataAllocator(BufferManager &buffer_manager, ColumnDataCollectionLifetime lifetime)
    : type(ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR) {
	alloc.buffer_manager = &buffer_manager;
	if (lifetime == ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES) {
		managed_result_set = ResultSetManager::Get(buffer_manager.GetDatabase()).Add(*this);
	}
}

ColumnDataAllocator::ColumnDataAllocator(ClientContext &context, ColumnDataAllocatorType allocator_type,
                                         ColumnDataCollectionLifetime lifetime)
    : type(allocator_type) {
	switch (type) {
	case ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR:
	case ColumnDataAllocatorType::HYBRID:
		alloc.buffer_manager = &BufferManager::GetBufferManager(context);
		if (lifetime == ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES) {
			managed_result_set = ResultSetManager::Get(context).Add(*this);
		}
		break;
	case ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR:
		alloc.allocator = &Allocator::Get(context);
		break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized column data allocator type"));
	}
}

ColumnDataAllocator::ColumnDataAllocator(ColumnDataAllocator &other) {
	type = other.GetType();
	switch (type) {
	case ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR:
	case ColumnDataAllocatorType::HYBRID:
		alloc.buffer_manager = other.alloc.buffer_manager;
		if (other.managed_result_set.IsValid()) {
			managed_result_set = ResultSetManager::Get(alloc.buffer_manager->GetDatabase()).Add(*this);
		}
		break;
	case ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR:
		alloc.allocator = other.alloc.allocator;
		break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized column data allocator type"));
	}
}

ColumnDataAllocator::~ColumnDataAllocator() {
	if (type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
		return;
	}
	if (managed_result_set.IsValid()) {
		D_ASSERT(type != ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR);
		auto db = managed_result_set.GetDatabase();
		if (db) {
			ResultSetManager::Get(*db).Remove(*this);
		}
		return;
	}
	for (auto &block : blocks) {
		block.GetHandle()->GetMemory().SetDestroyBufferUpon(DestroyBufferUpon::UNPIN);
	}
	blocks.clear();
}

BufferHandle ColumnDataAllocator::Pin(uint32_t block_id) {
	D_ASSERT(type == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR || type == ColumnDataAllocatorType::HYBRID);
	std::shared_ptr<BlockHandle> handle;
	if (shared) {
		// we only need to grab the lock when accessing the vector, because vector access is not thread-safe:
		// the vector can be resized by another thread while we try to access it
		absl::MutexLock guard(lock);
		handle = blocks[block_id].GetHandle();
	} else {
		handle = blocks[block_id].GetHandle();
	}
	return alloc.buffer_manager->Pin(handle);
}

BufferHandle ColumnDataAllocator::AllocateBlock(idx_t size) {
	D_ASSERT(type == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR || type == ColumnDataAllocatorType::HYBRID);
	auto max_size = MaxValue<idx_t>(size, GetBufferManager().GetBlockSize());
	BlockMetaData data;
	data.size = 0;
	data.capacity = NumericCast<uint32_t>(max_size);
	auto pin = alloc.buffer_manager->Allocate(MemoryTag::COLUMN_DATA, max_size, false);
	data.SetHandle(managed_result_set, pin.GetBlockHandle());
	blocks.push_back(std::move(data));
	if (partition_index.IsValid()) { // Set the eviction queue index logarithmically using RadixBits
		blocks.back().GetHandle()->GetMemory().SetEvictionQueueIndex(
		    RadixPartitioning::RadixBits(partition_index.GetIndex()));
	}
	allocated_size += max_size;
	return pin;
}

void ColumnDataAllocator::AllocateEmptyBlock(idx_t size) {
	auto allocation_amount = MaxValue<idx_t>(NextPowerOfTwo(size), 4096);
	if (!blocks.empty()) {
		idx_t last_capacity = blocks.back().capacity;
		auto next_capacity = MinValue<idx_t>(last_capacity * 2, last_capacity + Storage::DEFAULT_BLOCK_SIZE);
		allocation_amount = MaxValue<idx_t>(next_capacity, allocation_amount);
	}
	D_ASSERT(type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR);
	BlockMetaData data;
	data.size = 0;
	data.capacity = NumericCast<uint32_t>(allocation_amount);
	blocks.push_back(std::move(data));
	allocated_size += allocation_amount;
}

void ColumnDataAllocator::AssignPointer(uint32_t &block_id, uint32_t &offset, data_ptr_t pointer) {
	auto pointer_value = uintptr_t(pointer);
	if (sizeof(uintptr_t) == sizeof(uint32_t)) {
		block_id = uint32_t(pointer_value);
	} else if (sizeof(uintptr_t) == sizeof(uint64_t)) {
		block_id = uint32_t(pointer_value & 0xFFFFFFFF);
		offset = uint32_t(pointer_value >> 32);
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("ColumnDataCollection: Architecture not supported!?"));
	}
}

void ColumnDataAllocator::AllocateBuffer(idx_t size, uint32_t &block_id, uint32_t &offset,
                                         ChunkManagementState *chunk_state) {
	D_ASSERT(allocated_data.empty());
	if (blocks.empty() || blocks.back().Capacity() < size) {
		auto pinned_block = AllocateBlock(size);
		if (chunk_state) {
			D_ASSERT(!blocks.empty());
			auto new_block_id = blocks.size() - 1;
			chunk_state->handles[new_block_id] = std::move(pinned_block);
		}
	}
	auto &block = blocks.back();
	D_ASSERT(size <= block.capacity - block.size);
	block_id = NumericCast<uint32_t>(blocks.size() - 1);
	if (chunk_state && chunk_state->handles.find(block_id) == chunk_state->handles.end()) {
		// not guaranteed to be pinned already by this thread (if shared allocator)
		auto handle = blocks[block_id].GetHandle();
		chunk_state->handles[block_id] = alloc.buffer_manager->Pin(handle);
	}
	offset = block.size;
	block.size += size;
	if (chunk_state) {
		chunk_state->handles[block_id].GetMemory().SetUsedSize(block.size);
	} else {
		block.GetHandle()->GetMemory().SetUsedSize(block.size);
	}
}

void ColumnDataAllocator::AllocateMemory(idx_t size, uint32_t &block_id, uint32_t &offset,
                                         ChunkManagementState *chunk_state) {
	D_ASSERT(blocks.size() == allocated_data.size());
	if (blocks.empty() || blocks.back().Capacity() < size) {
		AllocateEmptyBlock(size);
		auto &last_block = blocks.back();
		auto allocated = alloc.allocator->Allocate(last_block.capacity);
		allocated_data.push_back(std::move(allocated));
	}
	auto &block = blocks.back();
	D_ASSERT(size <= block.capacity - block.size);
	AssignPointer(block_id, offset, allocated_data.back().get() + block.size);
	block.size += size;
}

void ColumnDataAllocator::AllocateData(idx_t size, uint32_t &block_id, uint32_t &offset,
                                       ChunkManagementState *chunk_state) {
	switch (type) {
	case ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR:
	case ColumnDataAllocatorType::HYBRID:
		if (shared) {
			absl::MutexLock guard(lock);
			AllocateBuffer(size, block_id, offset, chunk_state);
		} else {
			AllocateBuffer(size, block_id, offset, chunk_state);
		}
		break;
	case ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR:
		D_ASSERT(!shared);
		AllocateMemory(size, block_id, offset, chunk_state);
		break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized allocator type"));
	}
}

void ColumnDataAllocator::Reset() {
	for (auto &block : blocks) {
		block.size = 0;
	}
}

void ColumnDataAllocator::ResetPreserveLastBlock() {
	if (blocks.empty()) {
		return;
	}
	if (type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
		D_ASSERT(blocks.size() == allocated_data.size());
		if (blocks.size() > 1) {
			auto last_block = std::move(blocks.back());
			auto last_allocated = std::move(allocated_data.back());
			blocks.clear();
			allocated_data.clear();
			blocks.push_back(std::move(last_block));
			allocated_data.push_back(std::move(last_allocated));
		}
	} else if (blocks.size() > 1) {
		auto last_block = std::move(blocks.back());
		blocks.clear();
		blocks.push_back(std::move(last_block));
	}
	for (auto &block : blocks) {
		block.size = 0;
	}
	allocated_size = 0;
	for (auto &block : blocks) {
		allocated_size += block.capacity;
	}
}

data_ptr_t ColumnDataAllocator::GetDataPointer(ChunkManagementState &state, uint32_t block_id, uint32_t offset) {
	if (type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
		// in-memory allocator: construct pointer from block_id and offset
		if (sizeof(uintptr_t) == sizeof(uint32_t)) {
			uintptr_t pointer_value = uintptr_t(block_id);
			return (data_ptr_t)pointer_value; // NOLINT - convert from pointer value back to pointer
		} else if (sizeof(uintptr_t) == sizeof(uint64_t)) {
			uintptr_t pointer_value = (uintptr_t(offset) << 32) | uintptr_t(block_id);
			return (data_ptr_t)pointer_value; // NOLINT - convert from pointer value back to pointer
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("ColumnDataCollection: Architecture not supported!?"));
		}
	}
	D_ASSERT(state.handles.find(block_id) != state.handles.end());
	return state.handles[block_id].GetDataMutable() + offset;
}

void ColumnDataAllocator::UnswizzlePointers(ChunkManagementState &state, Vector &result,
                                            SwizzleMetaData &swizzle_segment, const VectorMetaData &string_heap_segment,
                                            const idx_t &v_offset, const bool &copied) {
	D_ASSERT(result.GetType().InternalType() == PhysicalType::VARCHAR);
	absl::MutexLock guard(lock);
	const auto old_base_ptr = char_ptr_cast(swizzle_segment.ptr);
	const auto new_base_ptr =
	    char_ptr_cast(GetDataPointer(state, string_heap_segment.block_id, string_heap_segment.offset));
	if (old_base_ptr == new_base_ptr) {
		return; // pointers are still valid
	}

	const auto &validity = FlatVector::Validity(result);
	const auto strings = FlatVector::GetDataMutable<string_t>(result);

	// recompute pointers
	const auto start = NumericCast<idx_t>(v_offset + swizzle_segment.offset);
	const auto end = start + NumericCast<idx_t>(swizzle_segment.count);
	for (idx_t i = start; i < end; i++) {
		auto &str = strings[i];
		if (!validity.RowIsValid(i) || str.IsInlined()) {
			continue;
		}
		const auto str_offset = str.GetPointer() - old_base_ptr;
		D_ASSERT(str_offset >= 0);
		str.SetPointer(new_base_ptr + str_offset);
#ifdef D_ASSERT_IS_ENABLED
		if (result.GetType() == LogicalType::VARCHAR) {
			str.Verify();
		}
#endif
	}

	if (!copied) {
		// if the data was not copied, we modified data on the blocks. store the new base ptr
		swizzle_segment.ptr = data_ptr_cast(new_base_ptr);
	}
}

void ColumnDataAllocator::SetDestroyBufferUponUnpin(uint32_t block_id) {
	blocks[block_id].GetHandle()->GetMemory().SetDestroyBufferUpon(DestroyBufferUpon::UNPIN);
}

std::shared_ptr<DatabaseInstance> ColumnDataAllocator::GetDatabase() const {
	if (!managed_result_set.IsValid()) {
		return nullptr;
	}
	auto db = managed_result_set.GetDatabase();
	if (!db) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONNECTION_DOES_NOT_EXIST),
		                ERR_MSG("Trying to access a query result after the database instance has been closed"));
	}
	return db;
}

Allocator &ColumnDataAllocator::GetAllocator() {
	if (type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
		return *alloc.allocator;
	}
	return alloc.buffer_manager->GetBufferAllocator();
}

BufferManager &ColumnDataAllocator::GetBufferManager() {
	if (type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("cannot obtain the buffer manager for in memory allocations"));
	}
	return *alloc.buffer_manager;
}

template <class BLOCK_IDS, class CONTAINS>
void ColumnDataAllocator::PinOnly(ChunkManagementState &state, const BLOCK_IDS &block_ids, CONTAINS &&contains) {
	if (type != ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR && type != ColumnDataAllocatorType::HYBRID) {
		return;
	}
	absl::erase_if(state.handles, [&](const auto &entry) { return !contains(NumericCast<uint32_t>(entry.first)); });
	for (const auto block_id : block_ids) {
		if (state.handles.find(block_id) == state.handles.end()) {
			state.handles[block_id] = Pin(block_id);
		}
	}
}

void ColumnDataAllocator::InitializeChunkState(ChunkManagementState &state, ChunkMetaData &chunk) {
	PinOnly(state, chunk.block_ids, [&](uint32_t block_id) { return chunk.block_ids.count(block_id) != 0; });
}

void ColumnDataAllocator::InitializeChunkState(ChunkManagementState &state, const std::vector<uint32_t> &sorted_block_ids) {
	PinOnly(state, sorted_block_ids,
	        [&](uint32_t block_id) { return absl::c_binary_search(sorted_block_ids, block_id); });
}

std::shared_ptr<BlockHandle> BlockMetaData::GetHandle() const {
	if (handle) {
		return handle;
	}
	auto res = weak_handle.lock();
	if (!res) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONNECTION_DOES_NOT_EXIST),
		                ERR_MSG("Trying to access a query result after the database instance has been closed"));
	}
	return res;
}

void BlockMetaData::SetHandle(ManagedResultSet &managed_result_set, std::shared_ptr<BlockHandle> handle_p) {
	if (managed_result_set.IsValid()) {
		managed_result_set.GetHandles().emplace_back(handle_p);
		weak_handle = handle_p;
	} else {
		handle = std::move(handle_p);
	}
}

uint32_t BlockMetaData::Capacity() {
	D_ASSERT(size <= capacity);
	return capacity - size;
}

} // namespace duckdb
