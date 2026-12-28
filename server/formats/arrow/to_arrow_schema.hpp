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

#include <list>
#include <span>

#include "iresearch/vector/data_chunk.hpp"
#include "server/formats/arrow/arrow.hpp"
#include "server/session/client_properties.hpp"

namespace duckdb {

class ArrowTypeExtensionData;
struct RuntimeConfig;
struct ArrowConverter {
  static void ToArrowSchema(ArrowSchema* out_schema,
                            std::span<const LogicalType> types,
                            std::span<const std::string> names,
                            ClientProperties& options);
};

//===--------------------------------------------------------------------===//
// Arrow Schema
//===--------------------------------------------------------------------===//
struct DuckDBArrowSchemaHolder {
  // unused in children
  std::vector<ArrowSchema> children;
  // unused in children
  std::vector<ArrowSchema*> children_ptrs;
  //! used for nested structures
  std::list<std::vector<ArrowSchema>> nested_children;
  std::list<std::vector<ArrowSchema*>> nested_children_ptr;
  //! This holds strings created to represent decimal types
  std::vector<std::unique_ptr<char[]>> owned_type_names;
  std::vector<std::unique_ptr<char[]>> owned_column_names;
  //! This holds any values created for metadata info
  std::vector<std::unique_ptr<char[]>> metadata_info;
  std::vector<std::unique_ptr<char[]>> extension_format;
};

std::unique_ptr<char[]> AddName(std::string_view name);

}  // namespace duckdb
