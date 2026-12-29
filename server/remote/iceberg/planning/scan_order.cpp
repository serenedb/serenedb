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

#include "server/remote/iceberg/planning/scan_order.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"
#include "server/remote/iceberg/statistics/predicate_stats.hpp"

namespace duckdb {
namespace {

static bool ScanOrderCompare(const Value& v1, const Value& v2,
                             OrderByStatistics stat_type) {
  return (stat_type == OrderByStatistics::MAX && v1 < v2) ||
         (stat_type == OrderByStatistics::MIN && v1 > v2);
}

struct IcebergOrderEntry {
  idx_t entry_idx;
  Value lower;
  Value upper;
  idx_t count;
};

}  // namespace

IcebergScanOrder::IcebergScanOrder() {}

IcebergScanOrder::~IcebergScanOrder() = default;

void IcebergScanOrder::Set(std::unique_ptr<RowGroupOrderOptions> new_options) {
  options = std::move(new_options);
  applied = false;
}

std::unique_ptr<RowGroupOrderOptions> IcebergScanOrder::CopyOptions() const {
  return options ? std::make_unique<RowGroupOrderOptions>(*options) : nullptr;
}

optional_ptr<const RowGroupOrderOptions> IcebergScanOrder::GetOptions() const {
  return options.get();
}

bool IcebergScanOrder::IsPending() const { return options && !applied; }

void IcebergScanOrder::Apply(
  ClientContext& context, const IcebergTableSchema& schema,
  bool has_matching_delete_manifests,
  std::vector<BoundIcebergManifestEntry>& manifest_entries) {
  if (!options || applied) {
    return;
  }
  applied = true;

  auto& opts = *options;
  if (opts.column_type != OrderByColumnType::NUMERIC ||
      opts.column_idx.HasChildren()) {
    return;
  }
  if (manifest_entries.size() <= 1) {
    return;
  }

  auto& schema_columns = schema.columns;
  auto schema_idx = opts.column_idx.GetPrimaryIndex();
  if (schema_idx >= schema_columns.size()) {
    return;
  }
  auto& order_column = *schema_columns[schema_idx];
  auto field_id = order_column.id;

  bool can_prune = opts.row_limit.IsValid();
  std::vector<IcebergOrderEntry> order_entries;
  order_entries.reserve(manifest_entries.size());
  for (idx_t i = 0; i < manifest_entries.size(); i++) {
    auto& data_file = manifest_entries[i].entry.data_file;
    auto lower_it = data_file.lower_bounds.find(field_id);
    auto upper_it = data_file.upper_bounds.find(field_id);
    if (lower_it == data_file.lower_bounds.end() ||
        upper_it == data_file.upper_bounds.end()) {
      return;
    }
    auto stats = IcebergPredicateStats::DeserializeBoundsForPruning(
      context, lower_it->second, upper_it->second, order_column.name,
      order_column.type);
    if (!stats.lower_bound || !stats.upper_bound ||
        stats.lower_bound->IsNull() || stats.upper_bound->IsNull()) {
      return;
    }
    auto null_it = data_file.null_value_counts.find(field_id);
    if (null_it == data_file.null_value_counts.end() || null_it->second > 0) {
      can_prune = false;
    }
    auto upper_bound = *stats.upper_bound;
    if (order_column.type.IsFloating()) {
      const auto nan_it = data_file.nan_value_counts.find(field_id);
      if (nan_it == data_file.nan_value_counts.end() || nan_it->second != 0) {
        upper_bound = Value("nan").DefaultCastAs(order_column.type);
      }
    }
    order_entries.push_back({i, *stats.lower_bound, std::move(upper_bound),
                             NumericCast<idx_t>(data_file.record_count)});
  }

  if (has_matching_delete_manifests) {
    can_prune = false;
  }

  const auto stat_type = opts.order_by;
  const bool ascending = opts.order_type == OrderType::ASCENDING;
  auto primary = [&](const IcebergOrderEntry& entry) -> const Value& {
    return stat_type == OrderByStatistics::MAX ? entry.upper : entry.lower;
  };
  auto opposite = [&](const IcebergOrderEntry& entry) -> const Value& {
    return stat_type == OrderByStatistics::MAX ? entry.lower : entry.upper;
  };

  absl::c_stable_sort(order_entries, [&](const IcebergOrderEntry& left,
                                         const IcebergOrderEntry& right) {
    return ascending ? primary(left) < primary(right)
                     : primary(right) < primary(left);
  });

  idx_t keep = order_entries.size();
  if (can_prune && opts.row_limit.GetIndex() > 0) {
    const auto row_limit = opts.row_limit.GetIndex();
    keep = 0;
    for (idx_t k = 0; k < order_entries.size(); k++) {
      const auto& frontier = primary(order_entries[k]);
      idx_t guaranteed = 0;
      for (idx_t j = 0; j < k; j++) {
        if (ScanOrderCompare(frontier, opposite(order_entries[j]), stat_type)) {
          guaranteed += order_entries[j].count;
        }
        if (guaranteed >= row_limit) {
          break;
        }
      }
      if (guaranteed >= row_limit) {
        break;
      }
      keep = k + 1;
    }
  }

  if (keep < order_entries.size()) {
    DUCKDB_LOG(context, IcebergLogType,
               "Iceberg Scan Order Pushdown, kept %llu of %llu 'data_file's "
               "for ORDER BY LIMIT %llu",
               keep, order_entries.size(), opts.row_limit.GetIndex());
  }

  std::vector<BoundIcebergManifestEntry> reordered;
  reordered.reserve(keep);
  for (idx_t i = 0; i < keep; i++) {
    reordered.push_back(manifest_entries[order_entries[i].entry_idx]);
  }
  manifest_entries = std::move(reordered);
}

}  // namespace duckdb
