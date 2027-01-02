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

#include "server/formats/multi_file/pushdown.hpp"

#include "server/formats/multi_file/hive_partitioning.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

MultiFilePushdownInfo::MultiFilePushdownInfo(
  TableIndex table_index, std::span<const Identifier> column_names,
  const std::vector<ColumnIndex>& column_indexes, ExtraOperatorInfo& extra_info)
  : table_index(table_index),
    column_names(column_names),
    column_indexes(column_indexes),
    extra_info(extra_info) {
  for (auto& col_id : column_indexes) {
    column_ids.push_back(col_id.GetPrimaryIndex());
  }
}

MultiFileDynamicPushdownInfo::MultiFileDynamicPushdownInfo(
  ClientContext& context, const MultiFileOptions& options,
  std::span<const Identifier> column_names,
  std::span<const LogicalType> column_types,
  const std::vector<ColumnIndex>& column_indexes, TableFilterSet& filters)
  : context(context),
    options(options),
    column_names(column_names),
    column_types(column_types),
    column_indexes(column_indexes),
    filters(filters) {
  for (auto& column_id : column_indexes) {
    column_ids.push_back(column_id.GetPrimaryIndex());
  }
}

std::unique_ptr<MultiFileList> PruneFiles(
  ClientContext& context, const MultiFileList& files,
  const MultiFileOptions& options, MultiFilePushdownInfo& info,
  std::vector<std::unique_ptr<Expression>>& filters) {
  if (!options.hive_partitioning && !options.filename) {
    return nullptr;
  }
  HivePartitioningFilterInfo filter_info;
  for (idx_t i = 0; i < info.column_ids.size(); i++) {
    if (IsVirtualColumn(info.column_ids[i])) {
      continue;
    }
    const auto& name =
      info.column_names[info.column_ids[i]].GetIdentifierName();
    if (options.filename && name == options.filename_column) {
      filter_info.filename_index = i;
    } else if (options.hive_partitioning) {
      filter_info.column_map.emplace(name, i);
    }
  }
  if (!filter_info.filename_index.IsValid() && filter_info.column_map.empty()) {
    return nullptr;
  }

  // FIXME: don't copy list until first file is filtered
  auto pruned = files.GetAllFiles();
  const auto count = pruned.size();
  HivePartitioning::ApplyFiltersToFileList(context, pruned, filters,
                                           filter_info, info);
  if (pruned.size() == count) {
    return nullptr;
  }
  return std::make_unique<SimpleMultiFileList>(std::move(pruned));
}

std::unique_ptr<MultiFileList> PruneFiles(
  const MultiFileList& files, const MultiFileDynamicPushdownInfo& pushdown) {
  const auto& options = pushdown.options;
  if (!options.hive_partitioning && !options.filename) {
    return nullptr;
  }
  const TableIndex table_index(0);
  ExtraOperatorInfo extra_info;
  MultiFilePushdownInfo info(table_index, pushdown.column_names,
                             pushdown.column_indexes, extra_info);
  std::vector<std::unique_ptr<Expression>> filters;
  for (const auto& entry : pushdown.filters) {
    const auto column =
      pushdown.column_indexes[entry.GetIndex()].GetPrimaryIndex();
    if (IsVirtualColumn(column)) {
      continue;
    }
    const BoundColumnRefExpression ref(
      pushdown.column_types[column],
      ColumnBinding(table_index, entry.GetIndex()));
    filters.push_back(ExpressionFilter::GetExpressionFilter(
                        entry.Filter(), "MultiFilePushdownInfo::Pushdown")
                        .ToExpression(ref));
  }
  return PruneFiles(pushdown.context, files, options, info, filters);
}

}  // namespace duckdb
