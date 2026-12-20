//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/buffer_pool_reservation.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <memory>
#include <utility>

#include "iresearch/common/enums/memory_tag.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/storage/buffer/memory_budget.hpp"

namespace duckdb {

enum class BlockState : uint8_t { BLOCK_UNLOADED = 0, BLOCK_LOADED = 1 };

class BufferPoolReservation {
public:
	BufferPoolReservation() noexcept = default;
	BufferPoolReservation(std::shared_ptr<SharedBudget> budget, MemoryTag tag) noexcept
	    : _budget(std::move(budget)), _tag(tag) {
	}
	BufferPoolReservation(BufferPoolReservation &&other) noexcept
	    : _budget(std::move(other._budget)), _size(std::exchange(other._size, 0)), _tag(other._tag) {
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
	idx_t Size() const noexcept {
		return _size;
	}
	[[nodiscard]] SharedBudget::Failure TryResize(idx_t size) noexcept;
	void Resize(idx_t size);

private:
	std::shared_ptr<SharedBudget> _budget;
	idx_t _size = 0;
	MemoryTag _tag = MemoryTag::UNKNOWN;
};

} // namespace duckdb
