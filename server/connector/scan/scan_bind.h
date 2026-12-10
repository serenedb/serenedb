////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include <array>
#include <functional>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <iresearch/storage/storage_info.hpp>
#include <iresearch/utils/assert.hpp>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "catalog/entry/inverted_index.h"
#include "connector/column_id.h"
#include "connector/functions/ts_offsets.h"
#include "connector/score_emit.h"
#include "connector/view_fast_path.h"
#include "search/store.h"

namespace sdb::catalog {

class SearchTableEntry;

}  // namespace sdb::catalog
namespace sdb::connector {

enum class ScanEntryKind : uint8_t {
  InvertedIndex,
  SearchTable,
  SearchTableIndex,
};

struct RowFilter {
  std::vector<ColumnId> columns;
  std::vector<duckdb::LogicalType> types;
  std::vector<std::shared_ptr<const irs::Filter>> leaves;
  std::shared_ptr<const duckdb::TableFilter> filter;
  uint8_t group = 0;
};

struct DeferredCheck {
  const irs::Filter* source;
  irs::field_id column;
  std::shared_ptr<const duckdb::TableFilter> check;
  uint8_t group = irs::ClauseGroups::kNone;
};

struct SearchSpec {
  std::shared_ptr<irs::Filter> filter;
  std::shared_ptr<const irs::Filter> index_only;
  std::shared_ptr<const irs::ClauseGroups> groups;
  std::vector<RowFilter> duals;
  std::vector<DeferredCheck> deferred;
  std::vector<std::shared_ptr<irs::Scorer>> filter_scorers;
  std::vector<RowFilter> row_filters;

  bool MatchAll() const noexcept { return !filter; }
};

struct ScoreSpec {
  std::optional<catalog::ScorerOptions> text;
  std::shared_ptr<const duckdb::Expression> top_k_expr;
  std::shared_ptr<const duckdb::Expression> top_offset_expr;
  std::optional<VectorScorerOptions> vector;
  std::optional<catalog::ScorerOptions> prune;
  std::optional<duckdb::OrderType> order;
  std::optional<size_t> top_k;
  size_t top_offset = 0;
  bool top_n_consumed = false;
  float static_floor = std::numeric_limits<float>::lowest();

  bool HasTopK() const noexcept { return top_k || top_k_expr; }
};

struct ScanOrderSpec {
  ColumnId column;
  duckdb::OrderType order_type;
  duckdb::OrderByNullType null_order;
  duckdb::OrderByStatistics order_by;
  duckdb::OrderByColumnType column_type;
  duckdb::StorageIndex storage;
  duckdb::idx_t skipped_groups = 0;
  duckdb::idx_t skipped_null_groups = 0;
  duckdb::optional_idx row_limit;

  bool Skips() const noexcept {
    return skipped_groups != 0 || skipped_null_groups != 0;
  }
};

struct OffsetsRequest {
  ColumnId column_id;
  ColumnId display_id = kInvalidColumnId;
  size_t limit = std::numeric_limits<size_t>::max();
  duckdb::idx_t bind_column = duckdb::DConstants::INVALID_INDEX;
};

struct OffsetsSpec {
  std::vector<OffsetsRequest> requests;

  bool Active() const noexcept { return !requests.empty(); }
};

enum class TsDictTermUses : uint8_t {
  None = 0,
  Full = 1,
  Min = 2,
  Max = 4,
};

ENABLE_BITMASK_ENUM(TsDictTermUses);

enum class TsDictColumn : uint8_t {
  Term,
  TermRaw,
  Count,
  Freq,
  Score,
};

class TsDictColumns {
 public:
  auto& operator[](this auto& self, TsDictColumn kind) noexcept {
    return self._columns[std::to_underlying(kind)];
  }

  auto begin() const noexcept { return _columns.begin(); }
  auto end() const noexcept { return _columns.end(); }

 private:
  using Columns =
    std::array<duckdb::idx_t, magic_enum::enum_count<TsDictColumn>()>;

  static constexpr Columns kNone = [] {
    Columns none{};
    none.fill(duckdb::DConstants::INVALID_INDEX);
    return none;
  }();

  Columns _columns = kNone;
};

struct TsDictRequest {
  irs::field_id field_id = irs::field_limits::invalid();
  irs::field_id display_id = irs::field_limits::invalid();
  std::shared_ptr<irs::Filter> having_filter;
  TsDictColumns bind_columns;
  TsDictTermUses term_uses = TsDictTermUses::None;
  irs::DictLayout layout = irs::DictLayout::String;
  bool nulls = false;
  bool bytes = false;
};

struct TsDictSpec {
  std::vector<TsDictRequest> requests;

  bool Active() const noexcept { return !requests.empty(); }

  TsDictRequest& For(irs::field_id field_id);
};

struct DeferredColumn {
  ColumnId column;
  bool column_stored = false;
};

struct DeferredClaim {
  std::vector<std::shared_ptr<const duckdb::Expression>> conjuncts;
  std::shared_ptr<const std::map<BindingKey, DeferredColumn>> columns;
  std::set<irs::field_id> analyzed_fields;
};

struct PlanCacheSpec {
  std::optional<DeferredClaim> deferred;
  bool declined_parameter = false;
};

struct LookupSpec {
  std::string label;
  bool supports_filters = true;
};

struct ViewSpec {
  duckdb::idx_t id = 0;
  std::string name;
  std::vector<std::string> column_names;
  std::optional<ViewFastPath> fast_path;
};

struct ScanColumns {
  std::vector<ColumnId> ids;
  std::vector<duckdb::LogicalType> types;
};

struct RelationSpec {
  duckdb::optional_ptr<duckdb::TableCatalogEntry> table_entry;
  duckdb::optional_ptr<const catalog::InvertedIndexEntry> inverted_index;
  std::shared_ptr<const catalog::InvertedIndexConfig> inverted_config;
  ScanEntryKind kind = ScanEntryKind::InvertedIndex;
  uint32_t row_group_size = 0;

  uint64_t RowGroupSize() const noexcept {
    return row_group_size != 0 ? row_group_size : DEFAULT_ROW_GROUP_SIZE;
  }
  bool IsInvertedIndex() const noexcept {
    return kind != ScanEntryKind::SearchTable;
  }
  bool IsSearchTable() const noexcept {
    return kind != ScanEntryKind::InvertedIndex;
  }
  const catalog::InvertedIndexConfig& ScannedIndex() const noexcept {
    SDB_ASSERT(inverted_config);
    return *inverted_config;
  }
  bool Stores(ColumnId column) const noexcept {
    if (IsSearchTable()) {
      return true;
    }
    const auto* info = ScannedIndex().FindColumnInfo(column);
    return info && info->IsStored();
  }
  bool StoresExpression(ColumnId field) const noexcept {
    return inverted_config && !inverted_config->StoredExpression(field).empty();
  }
  catalog::IndexTokenizers ResolveTokenizers(
    duckdb::ClientContext& context) const {
    return {context,
            inverted_index ? inverted_index->catalog : table_entry->catalog,
            inverted_config};
  }
};

struct ScanBindData final : duckdb::FunctionData {
  ScanColumns columns;
  RelationSpec relation;
  SearchSpec search;
  ScoreSpec score;
  std::optional<ScanOrderSpec> scan_order;
  std::optional<std::vector<duckdb::idx_t>> partitions_to_scan;
  OffsetsSpec offsets;
  TsDictSpec ts_dict;
  PlanCacheSpec plan_cache;
  LookupSpec lookup;
  std::optional<ViewSpec> view;
  bool share_payloads = false;

  duckdb::unique_ptr<duckdb::FunctionData> Copy() const final {
    return duckdb::make_uniq<ScanBindData>(*this);
  }
  bool Equals(const duckdb::FunctionData& other) const final;
  bool ReadsParametersAtExecution() const final;
  bool RegistersDataVersions() const final { return true; }
  bool IsPointRead() const final;

  search::Store& Storage() const;
  search::ReadView Read(duckdb::ClientContext& context) const;

  bool IsViewBacked() const noexcept { return view.has_value(); }
  bool DefersChecks() const noexcept {
    return offsets.requests.empty() && !score.vector;
  }
  bool KeepsColumnForms() const noexcept {
    return score.vector && score.vector->ChecksColumns();
  }
  bool ReadsRowsOnlySegments() const noexcept {
    return relation.kind != ScanEntryKind::InvertedIndex && !score.vector;
  }
  bool GroupsClaimsByColumn() const noexcept {
    return ReadsRowsOnlySegments() && !score.text && !score.order &&
           !ts_dict.Active() && !offsets.Active();
  }
  bool IsMatchAll() const noexcept {
    return search.MatchAll() && !score.vector.has_value();
  }
  bool ReadsEveryRow() const noexcept {
    return IsMatchAll() && search.deferred.empty() &&
           search.row_filters.empty() && !score.HasTopK() && !ts_dict.Active();
  }
  bool HasPushdowns() const noexcept;

  using ColumnVisitor =
    std::function<void(ColumnId, const duckdb::LogicalType&)>;

  std::string_view ColumnNameById(ColumnId col_id) const;
  duckdb::LogicalType ColumnTypeById(ColumnId col_id) const;
  duckdb::LogicalType FieldType(ColumnId col_id, irs::DictRef dict) const;
  std::string DisplayColumnName(ColumnId col_id) const;
  bool IsColumnNotNull(ColumnId col_id) const;
  void IterateColumns(const ColumnVisitor& cb) const;

  duckdb::idx_t RelationId() const {
    return view ? view->id : relation.table_entry->oid;
  }
  std::string_view RelationName() const;
  duckdb::unique_ptr<duckdb::NodeStatistics> Cardinality(
    duckdb::ClientContext& context) const;

  void AppendSummary(
    duckdb::InsertionOrderPreservingMap<duckdb::ExplainValue>& out) const;
};

duckdb::unique_ptr<duckdb::FunctionData> ScanBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  duckdb::vector<duckdb::LogicalType>& return_types,
  duckdb::vector<duckdb::Identifier>& names);

inline bool IsSereneDBScan(const duckdb::LogicalGet& get) {
  return get.function.bind == &ScanBind;
}

void ShareScanPayloads(const duckdb::PhysicalOperator& write_input);

duckdb::TableFunction BindSearchTableScan(
  duckdb::ClientContext& context, catalog::SearchTableEntry& entry,
  duckdb::unique_ptr<duckdb::FunctionData>& bind_data);

duckdb::unique_ptr<ScanBindData> RebindScan(duckdb::ClientContext& context,
                                            const duckdb::Identifier& catalog,
                                            duckdb::idx_t oid,
                                            ScanEntryKind kind);

bool LooksUpByPk(const ScanBindData& bind);

duckdb::idx_t ScanColumnOfStorage(const ScanBindData& bind,
                                  duckdb::idx_t storage_index);

std::optional<duckdb::LogicalType> GeneratedPkTypeOf(const ScanBindData& bind);

std::optional<PkSpec> ViewPkSpecOf(const ScanBindData& bind);

double SegmentBeamShare(double k, size_t segments) noexcept;

uint32_t ClampCandidates(double pool, double k, uint64_t live) noexcept;

void RefreshVectorKnobs(VectorScorerOptions& vs,
                        duckdb::ClientContext& context);

struct DeferredRowFilter {
  std::vector<ColumnId> columns;
  std::vector<duckdb::LogicalType> types;
  duckdb::unique_ptr<duckdb::TableFilter> filter;
  uint8_t group = 0;
};

struct DeferredBuild {
  std::shared_ptr<const irs::Filter> filter;
  std::shared_ptr<const irs::Filter> index_only;
  std::shared_ptr<const irs::ClauseGroups> groups;
  std::vector<std::shared_ptr<irs::Scorer>> scorers;
  std::vector<DeferredRowFilter> dual_filters;
  std::vector<DeferredCheck> checks;
};

DeferredBuild BuildDeferredFilter(duckdb::ClientContext& context,
                                  const ScanBindData& scan,
                                  const search::StoreVersion& reader);

struct ClaimedColumns {
  std::vector<ColumnId> columns;
  std::string key;
  bool checkable = false;
};

struct GroupedClaim {
  irs::Filter::ptr filter;
  std::shared_ptr<const irs::ClauseGroups> groups;
  std::vector<uint8_t> conjunct_groups;
  std::vector<uint8_t> deferred_groups;
};

std::optional<GroupedClaim> GroupClaim(
  std::span<const ClaimedColumns> conjuncts,
  absl::FunctionRef<std::unique_ptr<irs::BooleanFilter>(size_t)> make,
  const irs::OptimizeContext& optimize);

template<typename Row>
void OrderDuals(std::vector<Row>& duals, std::span<const size_t> conjunct_of,
                std::span<const ClaimedColumns> conjuncts,
                const GroupedClaim& grouped) {
  std::vector<size_t> order(duals.size());
  for (size_t i = 0; i != order.size(); ++i) {
    order[i] = i;
    duals[i].group = grouped.conjunct_groups[conjunct_of[i]];
  }
  absl::c_stable_sort(order, [&](size_t l, size_t r) {
    return std::tie(duals[l].group, conjuncts[conjunct_of[l]].key) <
           std::tie(duals[r].group, conjuncts[conjunct_of[r]].key);
  });
  std::vector<Row> sorted;
  sorted.reserve(duals.size());
  for (const auto i : order) {
    sorted.push_back(std::move(duals[i]));
  }
  duals = std::move(sorted);
}

bool RowsOnlySegment(const irs::SegmentView& segment);

std::optional<uint64_t> UniqueMatchBound(const ScanBindData& scan,
                                         const irs::Filter& filter);

std::optional<uint64_t> UniqueColumnBound(const ScanBindData& scan,
                                          ColumnId column,
                                          const duckdb::Expression& filter);

inline const irs::Scorer* ResolvePruneScorer(
  const std::optional<catalog::ScorerOptions>& topk,
  const irs::Scorer* scorer) {
  return topk && scorer && scorer->Compatible(*topk) ? scorer : nullptr;
}

}  // namespace sdb::connector
