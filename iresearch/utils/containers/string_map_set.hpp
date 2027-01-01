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

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

template<typename T>
using string_map_t = irs::containers::FlatHashMap<string_t, T>;

using string_set_t = irs::containers::FlatHashSet<string_t>;

}  // namespace duckdb
