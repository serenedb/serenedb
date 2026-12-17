#include "iresearch/storage/buffer/buffer_pool_reservation.hpp"

#include "iresearch/storage/buffer/buffer_pool.hpp"

namespace duckdb {

BufferPoolReservation::BufferPoolReservation(MemoryTag tag) : tag(tag) {
}

BufferPoolReservation::BufferPoolReservation(BufferPoolReservation &&src) noexcept : tag(src.tag) {
	size = src.size;
	src.size = 0;
}

BufferPoolReservation &BufferPoolReservation::operator=(BufferPoolReservation &&src) noexcept {
	Resize(0);
	tag = src.tag;
	size = src.size;
	src.size = 0;
	return *this;
}

BufferPoolReservation::~BufferPoolReservation() {
	D_ASSERT(size == 0);
}

void BufferPoolReservation::Resize(idx_t new_size) {
	if (new_size == size) {
		return;
	}
	auto &account = BufferPool::Get().Account(tag);
	if (new_size > size) {
		account.Overdraw(new_size - size);
	} else {
		account.Free(size - new_size);
	}
	size = new_size;
}

} // namespace duckdb
