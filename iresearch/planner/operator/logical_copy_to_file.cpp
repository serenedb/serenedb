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

#include "iresearch/planner/operator/logical_copy_to_file.hpp"

#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"

namespace duckdb {

void LogicalCopyToFile::Serialize(Serializer& serializer) const {
  LogicalOperator::Serialize(serializer);
  serializer.WriteProperty(200, "file_path", file_path);
  serializer.WriteProperty(201, "use_tmp_file", use_tmp_file);
  serializer.WriteProperty(202, "filename_pattern", filename_pattern);
  serializer.WriteProperty(203, "overwrite_or_ignore", overwrite_mode);
  serializer.WriteProperty(204, "per_thread_output", per_thread_output);
  serializer.WriteProperty(205, "partition_output", partition_output);
  serializer.WriteProperty(206, "partition_columns", partition_columns);
  serializer.WriteProperty(207, "names", names);
  serializer.WriteProperty(208, "expected_types", expected_types);
  serializer.WriteProperty(209, "options", copy_info->options);
  serializer.WriteProperty(210, "function_name", function.name);
  serializer.WriteProperty(213, "file_extension", file_extension);
  serializer.WriteProperty(214, "rotate", rotate);
  serializer.WriteProperty(215, "return_type", return_type);
  serializer.WritePropertyWithDefault(216, "write_partition_columns",
                                      write_partition_columns, true);
  serializer.WritePropertyWithDefault(217, "write_empty_file", write_empty_file,
                                      true);
  serializer.WritePropertyWithDefault(218, "preserve_order", preserve_order,
                                      PreserveOrderType::AUTOMATIC);
  serializer.WritePropertyWithDefault(219, "hive_file_pattern",
                                      hive_file_pattern, true);
  serializer.WritePropertyWithDefault(220, "file_size_bytes", file_size_bytes,
                                      optional_idx());
  serializer.WritePropertyWithDefault(221, "batch_size", batch_size,
                                      optional_idx());
  serializer.WritePropertyWithDefault(222, "batch_size_bytes", batch_size_bytes,
                                      optional_idx());
  serializer.WritePropertyWithDefault(223, "batches_per_file", batches_per_file,
                                      optional_idx());
  serializer.WritePropertyWithDefault(224, "order_columns", order_columns);
  serializer.WritePropertyWithDefault(225, "table_index", table_index,
                                      TableIndex(0));
  serializer.WritePropertyWithDefault<std::unique_ptr<Expression>>(
    226, "partition_path_expression", partition_path_expression);
  serializer.WritePropertyWithDefault(16611, "query_names", query_names);
}

std::vector<ColumnBinding> LogicalCopyToFile::GetColumnBindings() {
  idx_t return_column_count =
    GetCopyFunctionReturnLogicalTypes(return_type).size();
  std::vector<ColumnBinding> result;
  for (auto return_col_idx : ProjectionIndex::GetIndexes(return_column_count)) {
    result.emplace_back(table_index, return_col_idx);
  }
  return result;
}

std::vector<TableIndex> LogicalCopyToFile::GetTableIndex() const {
  return {table_index};
}

idx_t LogicalCopyToFile::EstimateCardinality(ClientContext& context) {
  return 1;
}

}  // namespace duckdb
