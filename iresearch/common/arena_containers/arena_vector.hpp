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

#include "iresearch/common/arena_stl_allocator.hpp"

#include <vector>

namespace duckdb {

template <class T>
using arena_vector = std::vector<T, arena_stl_allocator<T>>;

} // namespace duckdb
