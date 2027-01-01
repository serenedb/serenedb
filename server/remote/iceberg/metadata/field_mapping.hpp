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

#include <limits>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/json/document.hpp"

namespace duckdb {

struct IcebergFieldMapping {
 public:
  static void ParseFieldMappings(const JSONNode& fields,
                                 std::vector<IcebergFieldMapping>& mappings,
                                 idx_t& mapping_index,
                                 idx_t parent_mapping_index);

 public:
  //! field-id can be omitted for the root of a struct
  //! "Fields that exist in imported files but not in the Iceberg schema may
  //! omit field-id."
  int32_t field_id = std::numeric_limits<int32_t>::max();
  //! "Fields which exist only in the Iceberg schema and not in imported data
  //! files may use an empty names list."
  irs::containers::FlatHashMap<std::string, idx_t> field_mapping_indexes;

  bool operator==(const IcebergFieldMapping&) const = default;
};

}  // namespace duckdb
