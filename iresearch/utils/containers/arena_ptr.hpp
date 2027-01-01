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

#include <memory>

namespace duckdb {

//! Call destructor without attempting to free the memory
template<typename T>
struct arena_deleter {  // NOLINT: match stl case
  void operator()(T* pointer) { pointer->~T(); }
};

template<typename T>
using arena_ptr = std::unique_ptr<T, arena_deleter<T>>;

}  // namespace duckdb
