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

#include "iresearch/common/types.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

#include <functional>

namespace duckdb {

template <typename T>
using perfect_map_t = irs::containers::NodeHashMap<idx_t, T, std::identity>;

} // namespace duckdb
