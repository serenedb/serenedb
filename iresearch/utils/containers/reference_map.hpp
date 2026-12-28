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

#include <absl/hash/hash.h>

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

template<typename T>
struct ReferenceHashFunction {
  uint64_t operator()(const std::reference_wrapper<T>& ref) const {
    return absl::TableHash(&ref.get());
  }
};

template<typename T>
struct ReferenceEquality {
  bool operator()(const std::reference_wrapper<T>& a,
                  const std::reference_wrapper<T>& b) const {
    return &a.get() == &b.get();
  }
};

template<typename T, typename TGT>
using reference_map_t =
  irs::containers::FlatHashMap<std::reference_wrapper<T>, TGT,
                               ReferenceHashFunction<T>, ReferenceEquality<T>>;

template<typename T>
using reference_set_t =
  irs::containers::FlatHashSet<std::reference_wrapper<T>,
                               ReferenceHashFunction<T>, ReferenceEquality<T>>;

}  // namespace duckdb
