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

#include <span>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/multi_file/base_file_reader.hpp"
#include "server/formats/multi_file/options.hpp"

namespace duckdb {

struct MultiFileReader;
class TableFunctionFileReaderOptions;
class TableFunctionMultiFileWrapper;

class UnionByName {
 public:
  static void CombineUnionTypes(std::span<const std::string> new_names,
                                std::span<const LogicalType> new_types,
                                std::vector<LogicalType>& union_col_types,
                                std::vector<Identifier>& union_col_names,
                                NameIndex& union_names);

  //! Union all files(readers) by their col names
  static irs::TrackedVector<std::shared_ptr<BaseUnionData>> UnionCols(
    ClientContext& context, std::span<const OpenFileInfo> files,
    std::vector<LogicalType>& union_col_types,
    std::vector<Identifier>& union_col_names,
    TableFunctionFileReaderOptions& options, MultiFileOptions& file_options,
    MultiFileReader& multi_file_reader,
    TableFunctionMultiFileWrapper& interface);
};

}  // namespace duckdb
