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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/formats/multi_file/hive_partitioning.hpp"

namespace duckdb {

class MultiFileList;

enum class MultiFileColumnMappingMode : uint8_t {
  BY_NAME,
  BY_FIELD_ID,
};

struct MultiFileOptions {
  bool filename = false;
  bool hive_partitioning = false;
  bool auto_detect_hive_partitioning = true;
  bool union_by_name = false;
  bool hive_types_autocast = true;
  bool allow_empty = false;
  //! The maximum number of files that are opened to determine the schema - the
  //! schemas of the sampled files are combined into one.
  //! std::numeric_limits<idx_t>::max() samples every file
  idx_t maximum_sample_files = 1;
  //! Whether the schemas of the sampled files are combined into a union of
  //! their columns - files are then allowed to be missing columns of the
  //! combined schema, the way they are with union_by_name. This is how the
  //! schemas of sampled files are combined unless the reader combines them
  //! itself
  bool sampled_schema_is_union = true;
  MultiFileColumnMappingMode mapping = MultiFileColumnMappingMode::BY_NAME;
  //! Whether to add a "file_row_number" column with the row number of each row
  //! within its file - it is read from the row number virtual column of the
  //! reader
  bool file_row_number = false;
  bool add_generated_columns = true;
  //! (Optional) The schema of the scan, given by the "schema" option. Every
  //! file is mapped onto it - by field id when its columns are identified by
  //! INTEGER, by name otherwise - instead of the schema being read from the
  //! files
  std::vector<MultiFileColumnDefinition> schema;

  identifier_map_t<LogicalType> hive_types_schema;

  // Default/configurable name of the column containing the file names
  static constexpr const char* DEFAULT_FILENAME_COLUMN = "filename";
  std::string filename_column = DEFAULT_FILENAME_COLUMN;

  void AutoDetectHivePartitioning(MultiFileList& files, ClientContext& context);
  //! Whether every file has the hive partitions of the first one. Finds out the
  //! types of their values on the way
  bool DetectHivePartitions(MultiFileList& files, ClientContext& context);
  void FindHiveTypes(
    const absl::btree_map<std::string, std::string>& partitions);
  LogicalType GetHiveLogicalType(std::string_view hive_partition_column) const;
  Value GetHivePartitionValue(std::string_view base, std::string_view entry,
                              ClientContext& context) const;
  bool AnySet() const {
    return filename || hive_partitioning || union_by_name || !schema.empty();
  }
  //! Set "maximum_sample_files" from an option value - a positive count, or -1
  //! for all files
  void SetMaximumSampleFiles(const Identifier& key, const Value& val);
  //! Set "maximum_sample_files" from an option value, returning false if it is
  //! not a valid count
  bool TrySetMaximumSampleFiles(const Value& val);
  //! Whether the global schema is a union of the schemas of several files -
  //! individual files are then allowed to be missing columns that are present
  //! in the global schema
  bool SchemaIsUnion() const {
    return union_by_name ||
           (maximum_sample_files > 1 && sampled_schema_is_union);
  }
};

}  // namespace duckdb
