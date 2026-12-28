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

#include <absl/hash/hash.h>

#include <functional>
#include <utility>

#include "iresearch/common/arena_stl_allocator.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

template<typename KEY, typename VALUE>
using arena_unordered_map = irs::containers::NodeHashMap<
  KEY, VALUE, absl::Hash<KEY>, std::equal_to<KEY>,
  arena_stl_allocator<std::pair<const KEY, VALUE>>>;

}  // namespace duckdb
