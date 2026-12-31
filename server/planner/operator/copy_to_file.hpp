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

#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/formats/copy/overwrite_mode.hpp"
#include "server/formats/copy/temp_file.hpp"
#include "server/formats/multi_file/filename_pattern.hpp"
#include "server/function/copy_function.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/preserve_order.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

class LogicalCopyToFile : public LogicalOperator {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_COPY_TO_FILE;

 public:
  LogicalCopyToFile(CopyFunction function,
                    std::unique_ptr<FunctionData> bind_data,
                    std::unique_ptr<CopyInfo> copy_info, TableIndex table_index)
    : LogicalOperator(LogicalOperatorType::LOGICAL_COPY_TO_FILE),
      function(std::move(function)),
      bind_data(std::move(bind_data)),
      copy_info(std::move(copy_info)),
      table_index(table_index) {}

 public:
  CopyTempFile temp_file;
  CopyOverwriteMode overwrite_mode;
  bool per_thread_output;
  CopyFunction function;
  std::unique_ptr<FunctionData> bind_data;
  std::unique_ptr<CopyInfo> copy_info;
  TableIndex table_index;

  std::string file_path;
  FilenamePattern filename_pattern;
  std::string file_extension;
  optional_idx batch_size;
  optional_idx batch_size_bytes;
  optional_idx batches_per_file;
  optional_idx file_size_bytes;
  bool rotate;
  CopyFunctionReturnType return_type;

  bool partition_output;
  bool write_partition_columns;
  bool write_empty_file = true;
  bool hive_file_pattern = true;
  PreserveOrderType preserve_order = PreserveOrderType::AUTOMATIC;
  std::vector<idx_t> partition_columns;
  std::vector<BoundOrderByNode> order_columns;
  //! Directory of a partition's files relative to file_path (see
  //! PhysicalCopyToFile)
  std::unique_ptr<Expression> partition_path_expression;

  std::vector<Identifier> names;
  std::vector<Identifier> query_names;
  std::vector<LogicalType> expected_types;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override;
  idx_t EstimateCardinality(ClientContext& context) override { return 1; }
  void Serialize(Serializer& serializer) const override;
  std::vector<TableIndex> GetTableIndex() const final { return {table_index}; }

 protected:
  void ResolveTypes() override {
    types = GetCopyFunctionReturnLogicalTypes(return_type);
  }
};

}  // namespace duckdb
