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

#include <absl/strings/str_cat.h>

#include <array>
#include <iresearch/common/types/value.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <iresearch/search/filters/field_ref.hpp>
#include <iresearch/search/filters/filter.hpp>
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
#include <utility>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/object.hpp"
#include "catalog/oid.hpp"
#include "catalog/relation.hpp"
#include "connector/column_id.hpp"
#include "connector/functions/ts_offsets.hpp"
#include "connector/score_emit.hpp"
#include "connector/view_fast_path.hpp"
#include "search/index_form.hpp"
#include "search/layout.hpp"
#include "search/store.hpp"

namespace sdb::connector {

enum class ScanKind : uint8_t {
  ViewIndex,
  Table,
  TableIndex,
};

struct RowFilter {
  std::vector<ColumnId> columns;
  std::vector<duckdb::LogicalType> types;
  std::vector<std::shared_ptr<const irs::Filter>> leaves;
  std::shared_ptr<const duckdb::TableFilter> filter;
};

struct DeferredCheck {
  const irs::Filter* source;
  irs::field_id column;
  std::shared_ptr<const duckdb::TableFilter> check;
};

struct SearchSpec {
  std::shared_ptr<irs::Filter> filter;
  std::shared_ptr<const irs::Filter> index_only;
  std::vector<RowFilter> duals;
  std::vector<DeferredCheck> deferred;
  std::vector<std::shared_ptr<irs::Scorer>> filter_scorers;
  std::vector<RowFilter> row_filters;
  bool narrows_only = false;
  bool wants_sorted = false;
  uint64_t rows_wanted = std::numeric_limits<uint64_t>::max();

  bool MatchAll() const noexcept { return !filter; }
};

struct ScoreSpec {
  std::optional<irs::ScorerOptions> text;
  std::shared_ptr<const duckdb::Expression> top_k_expr;
  std::shared_ptr<const duckdb::Expression> top_offset_expr;
  std::optional<VectorScorerOptions> vector;
  std::optional<irs::ScorerOptions> prune;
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
  duckdb::optional_idx group_limit;
  bool single_key = true;
  bool keeps_any_groups = false;
  duckdb::idx_t cost_above = 0;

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

  bool Has(TsDictColumn kind) const noexcept {
    return (*this)[kind] != duckdb::DConstants::INVALID_INDEX;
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

struct TsDictGroup {
  duckdb::Value value;
  std::shared_ptr<const irs::Filter> rows;
};

struct TsDictRequest {
  irs::FieldRef field;
  irs::field_id display_id = irs::field_limits::invalid();
  std::shared_ptr<irs::Filter> having_filter;
  std::shared_ptr<const duckdb::Expression> value;
  std::vector<TsDictGroup> groups;
  TsDictColumns bind_columns;
  TsDictTermUses term_uses = TsDictTermUses::None;
  irs::DictLayout layout = irs::DictLayout::String;
  bool bytes = false;
};

struct TsDictSpec {
  std::vector<TsDictRequest> requests;

  bool Active() const noexcept { return !requests.empty(); }

  TsDictRequest& For(const irs::FieldRef& field);
};

struct DeferredColumn {
  ColumnId column;
  bool column_stored = false;
};

struct DeferredClaim {
  std::vector<std::shared_ptr<const duckdb::Expression>> conjuncts;
  std::vector<std::shared_ptr<const duckdb::Expression>> narrowing;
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
  std::vector<std::string> column_names;
  std::optional<ViewFastPath> fast_path;
};

struct ScanColumns {
  std::vector<ColumnId> ids;
  std::vector<duckdb::LogicalType> types;
};

struct RelationSpec {
  catalog::Oid oid = 0;
  catalog::Oid scanned = 0;
  const catalog::TableDefinition* table = nullptr;
  const catalog::IndexDefinition* index = nullptr;
  const catalog::Object* planned_table = nullptr;
  std::string name;
  search::Store* store = nullptr;
  search::LayoutPtr layout;
  const search::IndexConfig* config = nullptr;
  std::shared_ptr<const catalog::InstanceDirectory> directory;
  ScanKind kind = ScanKind::Table;
  bool temporary = false;
  uint32_t row_group_size = 0;

  std::string DisplayName() const {
    return absl::StrCat(temporary ? "pg_temp." : "", name);
  }

  uint64_t RowGroupSize() const noexcept {
    return row_group_size != 0 ? row_group_size : DEFAULT_ROW_GROUP_SIZE;
  }
  bool IsIndex() const noexcept { return kind != ScanKind::Table; }
  bool OnTable() const noexcept { return kind != ScanKind::ViewIndex; }
  bool Stores(ColumnId column) const noexcept {
    if (OnTable()) {
      return true;
    }
    const auto* info = config->FindColumnInfo(column);
    return info && info->IsStored();
  }
  bool StoresExpression(ColumnId field) const noexcept {
    return !config->StoredExpression(field).empty();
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

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<ScanBindData>(*this);
  }
  bool Equals(const duckdb::FunctionData& other) const final;
  bool ReadsParametersAtExecution() const final;
  bool IsPointRead() const final;

  search::ReadView Read(duckdb::ClientContext& context) const;

  bool IsViewBacked() const noexcept { return view.has_value(); }
  bool DefersChecks() const noexcept {
    return offsets.requests.empty() && !score.vector;
  }
  bool KeepsColumnForms() const noexcept {
    return score.vector && score.vector->ChecksColumns();
  }
  bool ReadsRowsOnlySegments() const noexcept {
    return relation.OnTable() && !score.vector;
  }
  bool IsMatchAll() const noexcept {
    return search.MatchAll() && !score.vector.has_value();
  }
  bool ReadsEveryRow() const noexcept {
    return IsMatchAll() && search.deferred.empty() &&
           search.row_filters.empty() && !score.HasTopK() && !ts_dict.Active();
  }
  bool HasPushdowns() const noexcept;

  std::optional<size_t> ViewColumnOf(ColumnId col_id) const;
  std::string_view ColumnNameById(ColumnId col_id) const;
  duckdb::LogicalType ColumnTypeById(ColumnId col_id) const;
  duckdb::LogicalType FieldType(ColumnId col_id, irs::DictRef dict) const;
  std::string DisplayColumnName(ColumnId col_id) const;
  std::string DisplayName(ColumnId col_id, irs::bytes_view path) const;
  bool IsColumnNotNull(ColumnId col_id) const;

  std::unique_ptr<duckdb::NodeStatistics> Cardinality(
    duckdb::ClientContext& context) const;

  void AppendSummary(
    duckdb::InsertionOrderPreservingMap<duckdb::ExplainValue>& out) const;
};

bool IsSereneDBScan(const duckdb::LogicalGet& get);

void ShareScanPayloads(const duckdb::PhysicalOperator& write_input);

std::unique_ptr<ScanBindData> BindScan(duckdb::ClientContext& context,
                                       const catalog::LocalRelation& relation);

bool LooksUpByPk(const ScanBindData& bind);

duckdb::idx_t ScanColumnOfStorage(const ScanBindData& bind,
                                  duckdb::idx_t storage_index);

std::optional<duckdb::LogicalType> GeneratedPkTypeOf(const ScanBindData& bind);

std::optional<PkSpec> ViewPkSpecOf(const ScanBindData& bind);

double SegmentBeamShare(double k, size_t segments) noexcept;

uint32_t ClampCandidates(double pool, double k, uint64_t live) noexcept;

void RefreshVectorKnobs(VectorScorerOptions& vs,
                        duckdb::ClientContext& context);

struct DeferredBuild {
  std::shared_ptr<const irs::Filter> filter;
  std::shared_ptr<const irs::Filter> index_only;
  std::vector<std::shared_ptr<irs::Scorer>> scorers;
  std::vector<RowFilter> duals;
  std::vector<DeferredCheck> checks;
};

DeferredBuild BuildDeferredFilter(duckdb::ClientContext& context,
                                  const ScanBindData& scan,
                                  const search::StoreVersion& reader);

std::span<const irs::SegmentView> FacetSegments(duckdb::ClientContext& context,
                                                const ScanBindData& bind,
                                                const irs::FieldRef& field);

bool RowsOnlySegment(const irs::SegmentView& segment);
bool DictionaryHoldsGroups(const irs::SegmentView& segment,
                           const irs::FieldRef& field);

std::optional<uint64_t> UniqueMatchBound(const ScanBindData& scan,
                                         const irs::Filter& filter);

std::optional<uint64_t> UniqueColumnBound(const ScanBindData& scan,
                                          ColumnId column,
                                          const duckdb::Expression& filter);

inline const irs::Scorer* ResolvePruneScorer(
  const std::optional<irs::ScorerOptions>& topk, const irs::Scorer* scorer) {
  return topk && scorer && scorer->Compatible(*topk) ? scorer : nullptr;
}

}  // namespace sdb::connector
