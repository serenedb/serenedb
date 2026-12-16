//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/arena_span.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <string>
#include "iresearch/utils/arena_allocator.hpp"

#include <cstring>
#include <new>
#include <string_view>
#include <type_traits>

namespace duckdb {

//! A list whose elements live in an irs::ArenaAllocator: decoded wire formats keep their lists in one, so a decoded
//! message is a few arena blocks instead of a vector per list. Appending past its capacity moves it to twice the
//! capacity in the arena, whose old storage is freed with the arena
template <class T>
class ArenaSpan {
	static_assert(std::is_trivially_destructible<T>::value, "arena elements are never destroyed");

public:
	ArenaSpan() = default;

	static ArenaSpan Allocate(irs::ArenaAllocator &arena, idx_t count) {
		ArenaSpan result;
		if (count == 0) {
			return result;
		}
		result.Grow(arena, UnsafeNumericCast<uint32_t>(count));
		for (idx_t i = 0; i < count; i++) {
			new (result.elements + i) T();
		}
		result.count = UnsafeNumericCast<uint32_t>(count);
		return result;
	}

	void Reserve(irs::ArenaAllocator &arena, idx_t needed) {
		if (count + needed > capacity) {
			Grow(arena, UnsafeNumericCast<uint32_t>(count + needed));
		}
	}

	T &Append(irs::ArenaAllocator &arena) {
		if (count == capacity) {
			Grow(arena, capacity ? capacity * 2 : 1);
		}
		new (elements + count) T();
		return elements[count++];
	}

	void push_back(irs::ArenaAllocator &arena, const T &value) { // NOLINT
		Append(arena) = value;
	}

	idx_t size() const {
		return count;
	}
	bool empty() const {
		return count == 0;
	}
	T &operator[](idx_t i) {
		D_ASSERT(i < count);
		return elements[i];
	}
	const T &operator[](idx_t i) const {
		D_ASSERT(i < count);
		return elements[i];
	}
	T *begin() {
		return elements;
	}
	T *end() {
		return elements + count;
	}
	const T *begin() const {
		return elements;
	}
	const T *end() const {
		return elements + count;
	}
	T &back() {
		D_ASSERT(count > 0);
		return elements[count - 1];
	}
	const T &back() const {
		D_ASSERT(count > 0);
		return elements[count - 1];
	}

private:
	void Grow(irs::ArenaAllocator &arena, uint32_t grown) {
		if constexpr (std::is_trivially_copyable<T>::value) {
			if (elements) {
				elements = reinterpret_cast<T *>(arena.Reallocate(
				    elements, capacity * sizeof(T), grown * sizeof(T)));
				capacity = grown;
				return;
			}
		}
		auto memory = reinterpret_cast<T *>(arena.AllocateAligned(grown * sizeof(T)));
		for (uint32_t i = 0; i < count; i++) {
			new (memory + i) T(std::move(elements[i]));
		}
		elements = memory;
		capacity = grown;
	}

	T *elements = nullptr;
	uint32_t count = 0;
	uint32_t capacity = 0;
};

} // namespace duckdb
