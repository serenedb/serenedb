//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/buffer_pool_reservation.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <utility>

#include "iresearch/common/enums/memory_tag.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/storage/buffer/memory_budget.hpp"

namespace duckdb {

enum class BlockState : uint8_t { BLOCK_UNLOADED = 0, BLOCK_LOADED = 1 };

class BufferPoolReservation {
public:
	BufferPoolReservation() noexcept = default;
	BufferPoolReservation(SharedBudget *budget, MemoryTag tag) noexcept : _budget(budget), _tag(tag) {
	}
	BufferPoolReservation(BufferPoolReservation &&other) noexcept
	    : _budget(std::exchange(other._budget, nullptr)), _size(std::exchange(other._size, 0)), _tag(other._tag) {
	}
	BufferPoolReservation &operator=(BufferPoolReservation &&other) noexcept;
	~BufferPoolReservation() {
		if (_size) {
			Resize(0);
		}
	}

	explicit operator bool() const noexcept {
		return static_cast<bool>(_budget);
	}
	SharedBudget &Budget() const noexcept {
		return *_budget;
	}
	MemoryTag Tag() const noexcept {
		return _tag;
	}
	void TakeCharge(BufferPoolReservation &&other) noexcept {
		SDB_ASSERT(_budget == other._budget && _tag == other._tag && !_size);
		_size = std::exchange(other._size, 0);
	}
	idx_t Size() const noexcept {
		return _size;
	}
	[[nodiscard]] SharedBudget::Failure TryResize(idx_t size) noexcept;
	void Resize(idx_t size);

private:
	SharedBudget *_budget = nullptr;
	idx_t _size = 0;
	MemoryTag _tag = MemoryTag::UNKNOWN;
};

} // namespace duckdb
