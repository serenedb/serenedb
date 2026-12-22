//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/reference_map.hpp"

#include <vector>

namespace duckdb {
class CatalogEntry;

using catalog_entry_set_t = reference_set_t<CatalogEntry>;

template <typename T>
using catalog_entry_map_t = reference_map_t<CatalogEntry, T>;

using catalog_entry_vector_t = std::vector<std::reference_wrapper<CatalogEntry>>;

} // namespace duckdb
