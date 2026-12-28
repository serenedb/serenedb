////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <compare>
#include <utility>

#include "iresearch/utils/constants.hpp"

namespace duckdb {

//! CRTP base for strongly typed index wrappers
template<typename T>
struct TypedIndex {
  TypedIndex() : index(DConstants::INVALID_INDEX) {}
  explicit TypedIndex(idx_t index) : index(index) {}

  idx_t index;

  bool IsValid() const { return index != DConstants::INVALID_INDEX; }

  auto operator<=>(const TypedIndex& rhs) const = default;
  template<typename H>
  friend H AbslHashValue(H state, const TypedIndex& value) {
    return H::combine(std::move(state), value.index);
  }
};

}  // namespace duckdb
