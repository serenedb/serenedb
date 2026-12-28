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

#include <functional>
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/arena_stl_allocator.hpp"

namespace duckdb {

template<typename KEY, typename VALUE>
using arena_unordered_map = irs::containers::FlatHashMap<
  KEY, VALUE, absl::Hash<KEY>, std::equal_to<KEY>,
  arena_stl_allocator<std::pair<const KEY, VALUE>>>;

}  // namespace duckdb
