#include "iresearch/storage/buffer/buffer_pool_reservation.hpp"

#include "iresearch/storage/buffer/buffer_pool.hpp"

namespace duckdb {

BufferPoolReservation::BufferPoolReservation(MemoryTag tag, BufferPool &pool) : tag(tag), pool(pool) {
}

BufferPoolReservation::BufferPoolReservation(BufferPoolReservation &&src) noexcept : tag(src.tag), pool(src.pool) {
	size = src.size;
	src.size = 0;
}

BufferPoolReservation &BufferPoolReservation::operator=(BufferPoolReservation &&src) noexcept {
	if (size != 0) {
		pool.GetAccount(tag).Free(size);
	}
	tag = src.tag;
	size = src.size;
	src.size = 0;
	return *this;
}

BufferPoolReservation::~BufferPoolReservation() {
	D_ASSERT(size == 0);
}

void BufferPoolReservation::Resize(idx_t new_size) {
	if (new_size > size) {
		pool.GetAccount(tag).Overdraw(new_size - size);
	} else if (new_size < size) {
		pool.GetAccount(tag).Free(size - new_size);
	}
	size = new_size;
}

} // namespace duckdb
