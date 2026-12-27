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

#include "iresearch/common/types/vector_buffer.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

//! Selection vector cache used for caching vector slices
struct SelCache {
  irs::containers::NodeHashMap<sel_t*, std::shared_ptr<VectorBuffer>> cache;
};

}  // namespace duckdb
