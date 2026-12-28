//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/typed_index.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"

#include <utility>
#include <compare>

namespace duckdb {

//! CRTP base for strongly typed index wrappers
template <class T>
struct TypedIndex {
	TypedIndex() : index(DConstants::INVALID_INDEX) {
	}
	explicit TypedIndex(idx_t index) : index(index) {
	}

	idx_t index;

	bool IsValid() const {
		return index != DConstants::INVALID_INDEX;
	}

	auto operator<=>(const TypedIndex &rhs) const = default;
	template <typename H>
	friend H AbslHashValue(H state, const TypedIndex &value) {
		return H::combine(std::move(state), value.index);
	}
};

} // namespace duckdb
