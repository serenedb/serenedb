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

#include <memory>
#include <span>
#include <vector>

#include "iresearch/io/files/file_list.hpp"
#include "iresearch/types/column_index.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/formats/multi_file/options.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/set.hpp"
#include "server/planner/operator/extra_operator_info.hpp"

namespace duckdb {

struct MultiFilePushdownInfo {
  MultiFilePushdownInfo(TableIndex table_index,
                        std::span<const Identifier> column_names,
                        const std::vector<ColumnIndex>& column_indexes,
                        ExtraOperatorInfo& extra_info);

  TableIndex table_index;
  std::span<const Identifier> column_names;
  std::vector<column_t> column_ids;
  std::vector<ColumnIndex> column_indexes;
  ExtraOperatorInfo& extra_info;
};

struct MultiFileDynamicPushdownInfo {
  MultiFileDynamicPushdownInfo(ClientContext& context,
                               const MultiFileOptions& options,
                               std::span<const Identifier> column_names,
                               std::span<const LogicalType> column_types,
                               const std::vector<ColumnIndex>& column_indexes,
                               TableFilterSet& filters);
  ClientContext& context;
  const MultiFileOptions& options;
  std::span<const Identifier> column_names;
  std::span<const LogicalType> column_types;
  const std::vector<ColumnIndex>& column_indexes;
  std::vector<column_t> column_ids;
  TableFilterSet& filters;
};

std::unique_ptr<MultiFileList> PruneFiles(
  ClientContext& context, const MultiFileList& files,
  const MultiFileOptions& options, MultiFilePushdownInfo& info,
  std::vector<std::unique_ptr<Expression>>& filters);
std::unique_ptr<MultiFileList> PruneFiles(
  const MultiFileList& files, const MultiFileDynamicPushdownInfo& pushdown);

}  // namespace duckdb
