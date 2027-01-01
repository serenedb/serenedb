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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/vector/buffer.hpp"

namespace duckdb {

//! Selection vector cache used for caching vector slices
struct SelCache {
  irs::containers::FlatHashMap<sel_t*, std::shared_ptr<VectorBuffer>> cache;
};

}  // namespace duckdb
