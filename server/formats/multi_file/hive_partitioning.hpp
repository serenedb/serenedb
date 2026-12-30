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

#include <absl/container/btree_map.h>

#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/execution/collection/partitioned_column_data.hpp"
#include "server/parser/tree_delete.hpp"

namespace duckdb {

struct MultiFilePushdownInfo;

struct HivePartitioningFilterInfo {
  irs::containers::FlatHashMap<std::string, column_t> column_map;
  bool hive_enabled;
  bool filename_enabled;
};

class HivePartitioning {
 public:
  //! The directory name that is written for a NULL partition value
  static constexpr const char* DEFAULT_PARTITION_NAME =
    "__HIVE_DEFAULT_PARTITION__";

 public:
  //! Parse a filename that follows the hive partitioning scheme
  static absl::btree_map<std::string, std::string> Parse(
    std::string_view filename);
  //! Prunes a list of filenames based on a set of filters, can be used by
  //! TableFunctions in the pushdown_complex_filter function to skip files with
  //! filename-based filters. Also removes the filters that always evaluate to
  //! true.
  static void ApplyFiltersToFileList(
    ClientContext& context, irs::TrackedVector<OpenFileInfo>& files,
    std::vector<std::unique_ptr<Expression>>& filters,
    const HivePartitioningFilterInfo& filter_info, MultiFilePushdownInfo& info);

  static Value GetValue(ClientContext& context, std::string_view key,
                        std::string_view value, const LogicalType& type);
  //! Escape a hive partition key or value using URL encoding
  static std::string Escape(std::string_view input) {
    return StringUtil::URLEncode(input);
  }
  //! Escape a non-NULL hive partition value, avoiding a collision with the NULL
  //! partition directory
  static std::string EscapeValue(std::string_view input);
  //! Unescape a hive partition key or value encoded using URL encoding
  static std::string Unescape(std::string_view input) {
    return StringUtil::URLDecode(input);
  }
  //! Whether the value is a null marker when detecting Hive partition types
  static bool IsNull(std::string_view input);
};

}  // namespace duckdb
