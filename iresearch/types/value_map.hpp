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

#include <absl/algorithm/container.h>

#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"

namespace duckdb {

struct ValueEquality {
  bool operator()(const Value& a, const Value& b) const {
    return a.type() == b.type() && Value::NotDistinctFrom(a, b);
  }
  bool operator()(const std::vector<Value>& a,
                  const std::vector<Value>& b) const {
    return absl::c_equal(a, b, *this);
  }
};

template<typename T>
using value_map_t =
  irs::containers::FlatHashMap<Value, T, absl::Hash<Value>, ValueEquality>;

using value_set_t =
  irs::containers::FlatHashSet<Value, absl::Hash<Value>, ValueEquality>;

template<typename T>
using vector_of_value_map_t =
  irs::TrackedFlatHashMap<std::vector<Value>, T, absl::Hash<std::vector<Value>>,
                          ValueEquality>;

}  // namespace duckdb
