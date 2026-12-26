////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/types/value.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

struct ValueHashFunction {
  uint64_t operator()(const Value& value) const {
    return (uint64_t)value.Hash();
  }
};

struct ValueEquality {
  bool operator()(const Value& a, const Value& b) const {
    return Value::NotDistinctFrom(a, b);
  }
};

template<typename T>
using value_map_t =
  irs::containers::NodeHashMap<Value, T, ValueHashFunction, ValueEquality>;

using value_set_t =
  irs::containers::NodeHashSet<Value, ValueHashFunction, ValueEquality>;

}  // namespace duckdb
