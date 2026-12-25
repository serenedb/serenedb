#include "iresearch/storage/buffer/buffer_pool_reservation.hpp"

#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {

BufferPoolReservation &BufferPoolReservation::operator=(BufferPoolReservation &&other) noexcept {
	if (this != &other) {
		Resize(0);
		_budget = std::exchange(other._budget, nullptr);
		_size = std::exchange(other._size, 0);
		_tag = other._tag;
	}
	return *this;
}

SharedBudget::Failure BufferPoolReservation::TryResize(idx_t size) noexcept {
	if (size == _size) {
		return {};
	}
	SDB_ASSERT(_budget);
	auto &pool = BufferPool::Get();
	if (size > _size) {
		if (const auto failure = pool.TryCharge(*_budget, _tag, size - _size)) {
			return failure;
		}
	} else {
		pool.Free(*_budget, _tag, _size - size);
	}
	_size = size;
	return {};
}

void BufferPoolReservation::Resize(idx_t size) {
	const auto charge = [&] {
		return TryResize(size);
	};
	if (const auto failure = charge()) {
		BufferPool::Get().ReclaimOrThrow(failure, size - _size, charge);
	}
}

} // namespace duckdb
