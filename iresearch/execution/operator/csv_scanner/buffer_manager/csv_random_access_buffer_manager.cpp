////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/execution/operator/csv_scanner/csv_random_access_buffer_manager.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_buffer.hpp"
#include "iresearch/formats/row_input.hpp"

namespace duckdb {

CSVRandomAccessBufferManager::CSVRandomAccessBufferManager(ClientContext &context_p, const CSVReaderOptions &options,
                                                           const OpenFileInfo &file_p, bool per_file_single_threaded_p,
                                                           std::unique_ptr<CSVFileHandle> file_handle_p)
    : CSVBufferManager(context_p, options, file_p, per_file_single_threaded_p, std::move(file_handle_p)) {
	Initialize();
}

void CSVRandomAccessBufferManager::Initialize() {
	cached_buffers.resize(KnownBufferCount());
}

std::shared_ptr<CSVBufferHandle> CSVRandomAccessBufferManager::MappedBuffer(const idx_t pos) const {
	const idx_t count = KnownBufferCount();
	if (pos >= count) {
		return nullptr;
	}
	const idx_t begin = pos * buffer_size;
	const idx_t size = KnownBufferSize(pos);
	mapped->Want(begin, begin + size);
	mapped->ReadInPlace(begin, begin + size);
	auto memory = mapped->Memory();
	return std::make_shared<CSVBufferHandle>(memory.buffer, memory.data + begin, size, buffer_size, pos + 1 == count,
	                                        pos);
}

std::shared_ptr<CSVBufferHandle> CSVRandomAccessBufferManager::GetBuffer(const idx_t pos) {
	if (mapped) {
		return MappedBuffer(pos);
	}
	std::shared_ptr<CSVBuffer> buffer;
	{
		absl::MutexLock parallel_lock(main_mutex);
		if (pos >= cached_buffers.size()) {
			return nullptr;
		}
		if (!cached_buffers[pos]) {
			cached_buffers[pos] = std::make_shared<CSVBuffer>(context, buffer_size, KnownBufferSize(pos),
			                                                 pos * buffer_size, pos, pos + 1 == cached_buffers.size());
		}
		buffer = cached_buffers[pos];
	}
	// the load of a fresh or evicted buffer runs inside Pin, under the buffer's own lock,
	// so loads of different buffers proceed in parallel
	return buffer->Pin(*file_handle, sniffing);
}

void CSVRandomAccessBufferManager::ResetBuffer(const idx_t buffer_idx) {
	absl::MutexLock parallel_lock(main_mutex);
	if (buffer_idx >= cached_buffers.size()) {
		// Nothing to reset
		return;
	}
	cached_buffers[buffer_idx].reset();
}

bool CSVRandomAccessBufferManager::Done() const {
	// all buffer extents are known from construction
	return true;
}

void CSVRandomAccessBufferManager::ResetBufferManager() {
	cached_buffers.clear();
	Initialize();
}

} // namespace duckdb
