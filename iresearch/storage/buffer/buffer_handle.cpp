#include "iresearch/storage/buffer/buffer_handle.hpp"

#include "iresearch/storage/block_manager.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/buffer/block_handle.hpp"

namespace duckdb {

BufferHandle::BufferHandle(std::shared_ptr<BlockHandle> handle_p, optional_ptr<FileBuffer> node_p)
    : memory(handle_p ? &handle_p->GetMemory() : nullptr), handle(std::move(handle_p)), node(node_p) {
}

std::shared_ptr<BlockHandle> BufferHandle::GetBlockHandle() const {
	if (handle || !memory) {
		return handle;
	}
	return memory->GetOwner();
}

void BufferHandle::Destroy() {
	if (!memory || !IsValid()) {
		return;
	}
	memory->GetBufferManager().Unpin(*memory);
	memory = nullptr;
	handle.reset();
	node = nullptr;
}

FileBuffer &BufferHandle::GetFileBuffer() {
	D_ASSERT(node);
	return *node;
}

} // namespace duckdb
