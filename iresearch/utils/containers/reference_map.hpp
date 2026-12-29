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

#include <concepts>
#include <functional>
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

template<typename T>
class ReferenceKey {
 public:
  ReferenceKey(T& object) noexcept : object(&object) {}
  template<typename U>
    requires std::convertible_to<U*, T*>
  ReferenceKey(std::reference_wrapper<U> reference) noexcept
    : object(&reference.get()) {}

  T& get() const noexcept { return *object; }
  operator T&() const noexcept { return *object; }

  bool operator==(const ReferenceKey& other) const = default;
  template<typename H>
  friend H AbslHashValue(H state, const ReferenceKey& key) {
    return H::combine(std::move(state), key.object);
  }

 private:
  T* object;
};

template<typename T, typename TGT>
using reference_map_t = irs::containers::FlatHashMap<ReferenceKey<T>, TGT>;

template<typename T>
using reference_set_t = irs::containers::FlatHashSet<ReferenceKey<T>>;

}  // namespace duckdb
