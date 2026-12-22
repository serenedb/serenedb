//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/arena_containers/arena_vector.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/memory/arena_stl_allocator.hpp"

#include <vector>

namespace duckdb {

template <class T>
using arena_vector = std::vector<T, arena_stl_allocator<T>>;

} // namespace duckdb
