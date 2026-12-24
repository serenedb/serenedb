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

#include "connector/scan/scan_bind.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <cmath>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/execution/operator/scan/physical_table_scan.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/boolean_rules.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/filters/vector_exact_filter.hpp>
#include <iresearch/search/filters/vector_radius_filter.hpp>
#include <iresearch/search/filters/vector_similarity_filter.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/settings.hpp>
#include <magic_enum/magic_enum.hpp>
#include <ranges>

#include "catalog/print.h"
#include "catalog/search_path.h"
#include "catalog/session.h"
#include "catalog/transaction.h"
#include "catalog/view.h"
#include "connector/optimizer/iresearch_plan.h"
#include "connector/scan/deferred_check.h"
#include "connector/scan/scan_function.h"
#include "connector/search_filter_builder.hpp"
#include "connector/table_columns.h"
#include "query/config.h"
#include "search/scorer_options.h"
#include "search/store.h"
#include "search/writes.h"

namespace sdb::connector {
namespace {

using FieldSet = irs::containers::FlatHashSet<irs::field_id>;

enum class KeyKinds : uint8_t {
  Unique,
  All,
};

bool OfKinds(const catalog::Constraint& constraint, KeyKinds kinds) {
  if (constraint.columns.size() != 1) {
    return false;
  }
  return constraint.IsKey()
           ? kinds == KeyKinds::All || !constraint.deferred
           : kinds == KeyKinds::All &&
               constraint.type == catalog::Constraint::Type::Foreign;
}

FieldSet KeyTermFields(const ScanBindData& bind, KeyKinds kinds) {
  FieldSet fields;
  if (!bind.relation.OnTable()) {
    return fields;
  }
  const auto& table = *bind.relation.table;
  const auto& config = *bind.relation.config;
  for (const auto& constraint : table.constraints) {
    if (!OfKinds(constraint, kinds)) {
      continue;
    }
    fields.insert(constraint.oid);
    const auto& column = *ColumnOf(table, constraint.columns.front());
    const auto type = column.type.id();
    const auto term = config.TermField(column.storage);
    const auto* entry = config.LookupField(term).entry;
    if (entry && entry->IsTermDict() && !entry->HasJsonLeafFields() &&
        (!entry->HasTextDictionary() || entry->is_keyword) &&
        type != duckdb::LogicalTypeId::LIST &&
        type != duckdb::LogicalTypeId::ARRAY) {
      fields.insert(term);
    }
  }
  return fields;
}

std::optional<uint64_t> KeyValueCount(const duckdb::Expression& filter) {
  switch (filter.GetExpressionType()) {
    case duckdb::ExpressionType::COMPARE_EQUAL: {
      auto type = duckdb::ExpressionType::INVALID;
      if (!duckdb::BoundComparisonExpression::IsComparison(filter) ||
          !duckdb::ExpressionFilter::TryGetColumnConstantComparison(
            filter.Cast<duckdb::BoundFunctionExpression>(), type)) {
        return std::nullopt;
      }
      return 1;
    }
    case duckdb::ExpressionType::CONJUNCTION_AND: {
      std::optional<uint64_t> bound;
      for (const auto& child :
           filter.Cast<duckdb::BoundConjunctionExpression>().GetChildren()) {
        if (const auto rows = KeyValueCount(*child)) {
          bound = bound ? std::min(*bound, *rows) : *rows;
        }
      }
      return bound;
    }
    default:
      return std::nullopt;
  }
}

std::optional<uint64_t> UniqueMatches(const irs::Filter& filter,
                                      const FieldSet& unique) {
  if (filter.type() == irs::Type<irs::ByTerm>::id()) {
    if (unique.contains(irs::utils::downCast<irs::ByTerm>(filter).field_id())) {
      return 1;
    }
    return std::nullopt;
  }
  if (filter.type() != irs::Type<irs::BooleanFilter>::id()) {
    return std::nullopt;
  }
  const auto& node = irs::utils::downCast<irs::BooleanFilter>(filter);
  std::optional<uint64_t> bound;
  const auto tighten = [&](uint64_t rows) {
    bound = bound ? std::min(*bound, rows) : rows;
  };
  for (const auto& term : node.Terms(irs::Occur::Must)) {
    if (unique.contains(term.field)) {
      tighten(1);
    }
  }
  for (const auto& child : node.Filters(irs::Occur::Must)) {
    if (const auto rows = UniqueMatches(*child, unique)) {
      tighten(*rows);
    }
  }
  if (bound || node.Size(irs::Occur::Must) != 0 ||
      node.Size(irs::Occur::Should) == 0 || node.MinShouldMatch() == 0) {
    return bound;
  }
  uint64_t rows = 0;
  for (const auto& term : node.Terms(irs::Occur::Should)) {
    if (!unique.contains(term.field)) {
      return std::nullopt;
    }
    ++rows;
  }
  for (const auto& child : node.Filters(irs::Occur::Should)) {
    const auto child_rows = UniqueMatches(*child, unique);
    if (!child_rows) {
      return std::nullopt;
    }
    rows += *child_rows;
  }
  return rows;
}

bool IsSingleColumnKey(const ScanBindData& bind, ColumnId column,
                       KeyKinds kinds) {
  const auto& table = *bind.relation.table;
  const auto* found = FindColumn(table, column);
  return found && absl::c_any_of(
                    table.constraints, [&](const catalog::Constraint& key) {
                      return OfKinds(key, kinds) &&
                             key.columns.front() == found->oid;
                    });
}

bool PinsKey(const ScanBindData& bind, const DeferredClaim& claim,
             KeyKinds kinds) {
  if (!claim.columns) {
    return false;
  }
  return absl::c_any_of(
    claim.conjuncts,
    [&](const std::shared_ptr<const duckdb::Expression>& conjunct) {
      if (conjunct->GetExpressionType() !=
            duckdb::ExpressionType::COMPARE_EQUAL ||
          !duckdb::BoundComparisonExpression::IsComparison(*conjunct)) {
        return false;
      }
      const auto& comparison =
        conjunct->Cast<duckdb::BoundFunctionExpression>();
      const auto& left = duckdb::BoundComparisonExpression::Left(comparison);
      const auto& right = duckdb::BoundComparisonExpression::Right(comparison);
      const bool column_left =
        left.GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF;
      const auto& column = column_left ? left : right;
      const auto& value = column_left ? right : left;
      if (column.GetExpressionClass() !=
            duckdb::ExpressionClass::BOUND_COLUMN_REF ||
          !value.IsScalar() || value.IsVolatile()) {
        return false;
      }
      const auto it = claim.columns->find(MakeBindingKey(
        column.Cast<duckdb::BoundColumnRefExpression>().Binding()));
      return it != claim.columns->end() &&
             IsSingleColumnKey(bind, it->second.column, kinds);
    });
}

bool PinsKeyValue(const ScanBindData& bind, KeyKinds kinds) {
  if (!bind.relation.OnTable() || bind.score.vector || bind.score.HasTopK() ||
      bind.ts_dict.Active() || bind.offsets.Active()) {
    return false;
  }
  if (bind.plan_cache.deferred) {
    return PinsKey(bind, *bind.plan_cache.deferred, kinds);
  }
  if (!bind.search.filter) {
    return false;
  }
  const auto bound =
    UniqueMatches(*bind.search.filter, KeyTermFields(bind, kinds));
  return bound && *bound <= 1;
}

uint64_t EstimateFilterMatchCount(const irs::Filter& filter, uint64_t live_docs,
                                  const FieldSet& unique) {
  const auto type = filter.type();
  if (type == irs::Type<irs::All>::id()) {
    return live_docs;
  }
  if (type == irs::Type<irs::Empty>::id()) {
    return 0;
  }
  if (const auto rows = UniqueMatches(filter, unique)) {
    return std::max<uint64_t>(std::min(*rows, live_docs), 1U);
  }
  constexpr double kDefaultFilterSelectivity = 0.2;
  return std::max<uint64_t>(
    static_cast<uint64_t>(live_docs * kDefaultFilterSelectivity), 1U);
}

std::unique_ptr<duckdb::NodeStatistics> TsDictEstimation(
  duckdb::ClientContext& context, const ScanBindData& bind) {
  const auto reader = bind.Read(context).version->Segments();
  uint64_t estimate = 0;
  for (const auto& req : bind.ts_dict.requests) {
    const uint64_t rows = [&] -> uint64_t {
      if (req.term_uses == (TsDictTermUses::Min | TsDictTermUses::Max)) {
        return 2;
      }
      if (req.term_uses == TsDictTermUses::Min ||
          req.term_uses == TsDictTermUses::Max) {
        return 1;
      }
      uint64_t terms = 0;
      for (const auto& segment : reader) {
        if (const auto* field = segment.Field(
              req.field_id,
              {.layout = req.layout, .member = irs::DictMember::Strings})) {
          terms += field->size();
        }
      }
      return std::max<uint64_t>(terms, 1);
    }();
    estimate += req.having_filter
                  ? EstimateFilterMatchCount(*req.having_filter, rows, {})
                  : rows;
  }
  return std::make_unique<duckdb::NodeStatistics>(estimate);
}

std::string Qualifier(duckdb::ClientContext& context,
                      const catalog::Object& object) {
  const auto& view = context.View();
  if (!catalog::IsSession(object.header.oid) &&
      view.PlaceOf(object) == context.Session().Place()) {
    return {};
  }
  auto name = catalog::Printer{view, context.Session().Place()}.Name(object);
  name.resize(name.rfind('.') + 1);
  return name;
}

void SetTable(ScanBindData& data, const catalog::Object& object,
              ScanKind kind) {
  const auto& table = object.As<catalog::TableDefinition>();
  auto& relation = data.relation;
  relation.oid = object.header.oid;
  relation.table = &table;
  relation.planned_table = &object;
  relation.kind = kind;
  relation.store = &object.RunningAs<search::Store>();
  relation.row_group_size = relation.config->row_group_size;
  data.lookup.label = "search";
  data.score.prune = relation.store->TopKScorer();
  data.columns.ids.reserve(table.columns.size());
  data.columns.types.reserve(table.columns.size());
  for (const auto& column : table.columns) {
    data.columns.ids.emplace_back(column.storage);
    data.columns.types.emplace_back(column.type);
  }
}

void SetView(duckdb::ClientContext& context, ScanBindData& data,
             const catalog::Object& object, const catalog::Object& index) {
  const auto& definition = index.As<catalog::IndexDefinition>();
  auto& relation = data.relation;
  relation.oid = object.header.oid;
  relation.kind = ScanKind::ViewIndex;
  relation.store = &index.RunningAs<search::Store>();
  relation.row_group_size = relation.config->row_group_size;
  data.score.prune = relation.config->top_k_scorer;
  auto& spec = data.view.emplace();
  spec.fast_path = ResolveViewFastPath(
    context, object.As<catalog::ViewDefinition>(), definition.options);
  data.lookup.supports_filters =
    spec.fast_path && spec.fast_path->supports_filters;
  data.lookup.label =
    spec.fast_path ? FormatLookupLabel(*spec.fast_path) : "view";
  const auto columns = duckdb::Binder::ColumnsOfView(context, object);
  data.columns.ids.reserve(columns.size());
  data.columns.types.reserve(columns.size());
  irs::containers::ReserveMore(spec.column_names, columns.size());
  for (const auto& column : columns) {
    data.columns.ids.emplace_back(data.columns.ids.size());
    data.columns.types.emplace_back(column.type);
    spec.column_names.emplace_back(column.name);
  }
}

float AutoRescoreWidth(irs::VectorQuantization quant, uint32_t nb_bits,
                       irs::AnnKind kind) noexcept {
  const bool ivf = kind == irs::AnnKind::Ivf;
  switch (quant) {
    case irs::VectorQuantization::None:
    case irs::VectorQuantization::FP16:
    case irs::VectorQuantization::BF16:
      return 0.f;
    case irs::VectorQuantization::SQ8:
      return 2.f;
    case irs::VectorQuantization::RaBitQ:
      return nb_bits > 1 ? 3.f : 2.f;
    case irs::VectorQuantization::OSQ:
      if (nb_bits > 2) {
        return 7.f;
      }
      return ivf ? 3.f : 2.f;
    case irs::VectorQuantization::TQ:
      return 3.f;
    case irs::VectorQuantization::BQ:
      return ivf ? 1.f : 3.f;
    case irs::VectorQuantization::USQ8:
      return 4.f;
    case irs::VectorQuantization::PQ:
      return ivf ? 2.f : 3.f;
    case irs::VectorQuantization::SQ4:
      return 5.f;
    case irs::VectorQuantization::USQ4:
      return 6.f;
  }
  return 0.f;
}

float AnnRescoreWidth(duckdb::ClientContext& context,
                      const VectorScorerOptions& vs) {
  if (vs.quant == irs::VectorQuantization::None) {
    return 0.f;
  }
  const auto z = irs::GetDoubleSetting(context, "sdb_ann_rescore_width");
  return z < 0.0 ? AutoRescoreWidth(vs.quant, vs.nb_bits, vs.kind)
                 : static_cast<float>(z);
}

template<typename AnnFilter>
std::unique_ptr<AnnFilter> MakeAnnFilter(
  const VectorScorerOptions& vs, std::shared_ptr<const irs::Filter> inner,
  std::shared_ptr<const irs::Filter> index_part, bool has_column_part) {
  auto f = std::make_unique<AnnFilter>();
  *f->mutable_field_id() = vs.field_id;
  auto* o = f->mutable_options();
  o->query = vs.query_vector;
  o->column_id = vs.field_id;
  o->ann_id = vs.ann_id;
  o->metric = vs.metric;
  o->quant = vs.quant;
  o->inner = std::move(inner);
  o->index_part = std::move(index_part);
  o->has_column_part = has_column_part;
  return f;
}

}  // namespace

std::unique_ptr<ScanBindData> BindScan(duckdb::ClientContext& context,
                                       const catalog::CatalogVersion& version,
                                       const catalog::Object& relation) {
  SDB_IF_FAILURE("connector::ScanBind") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  auto data = std::make_unique<ScanBindData>();
  auto& spec = data->relation;
  spec.scanned = relation.header.oid;
  spec.name = relation.header.name;
  spec.qualifier = Qualifier(context, relation);
  auto& writes = context.Transaction().Writes();
  if (relation.header.kind == catalog::Kind::Table) {
    spec.config =
      writes.ConfigOf(context, relation.RunningAs<search::Store>(), 0);
    SetTable(*data, relation, ScanKind::Table);
    return data;
  }
  spec.index = &relation.As<catalog::IndexDefinition>();
  const auto& host = *version.Find(relation.header.parent);
  if (host.header.kind == catalog::Kind::View) {
    spec.config =
      writes.ConfigOf(context, relation.RunningAs<search::Store>(), 0);
    SetView(context, *data, host, relation);
    return data;
  }
  spec.config = writes.ConfigOf(context, host.RunningAs<search::Store>(),
                                relation.header.oid);
  if (!spec.config) {
    search::ThrowConcurrentUpdate();
  }
  SetTable(*data, host, ScanKind::TableIndex);
  return data;
}

double SegmentBeamShare(double k, size_t segments) noexcept {
  if (segments <= 1) {
    return k;
  }
  const double n = static_cast<double>(segments);
  const double mean = k / n;
  const double sd = std::sqrt(mean * (1.0 - 1.0 / n));
  return std::min(k, std::max(16.0, std::ceil(mean + 3.0 * sd)));
}

uint32_t ClampCandidates(double pool, double k, uint64_t live) noexcept {
  return static_cast<uint32_t>(
    std::min({pool, std::max(k, static_cast<double>(live)),
              static_cast<double>(std::numeric_limits<uint32_t>::max())}));
}

void RefreshVectorKnobs(VectorScorerOptions& vs,
                        duckdb::ClientContext& context) {
  const auto count = [&](std::string_view name) {
    const auto n = irs::GetSignedIntSetting(context, name);
    return n < 0 ? 0 : static_cast<uint32_t>(n);
  };
  const auto mode = [&]<typename E>(std::string_view name, E fallback) {
    static constexpr auto kNames = magic_enum::enum_names<E>();
    const auto i = irs::GetEnumSetting(context, name, kNames);
    return i < kNames.size() ? static_cast<E>(i) : fallback;
  };
  vs.nprobe = count("sdb_ivf_search_nprobe");
  vs.min_search_fanout = count("sdb_ivf_min_search_fanout");
  vs.max_search_fanout = count("sdb_ivf_max_search_fanout");
  vs.ef_search = count("sdb_hnsw_ef_search");
  vs.hnsw_filter_mode = mode("sdb_hnsw_filter_mode", irs::HnswFilterMode::Auto);
  vs.hnsw_column_filter =
    mode("sdb_hnsw_column_filter", irs::HnswColumnFilter::Auto);
  vs.exact = irs::GetBoolSetting(context, "sdb_ann_force_exact");
  vs.rescore_width = AnnRescoreWidth(context, vs);
}

TsDictRequest& TsDictSpec::For(irs::field_id field_id) {
  const auto it = absl::c_find_if(
    requests,
    [field_id](const TsDictRequest& req) { return req.field_id == field_id; });
  if (it != requests.end()) {
    return *it;
  }
  return requests.emplace_back(
    TsDictRequest{.field_id = field_id, .display_id = field_id});
}

bool ScanBindData::Equals(const duckdb::FunctionData& other) const {
  const auto& o = other.Cast<ScanBindData>();
  if (view.has_value() != o.view.has_value()) {
    return false;
  }
  if (columns.ids != o.columns.ids ||
      partitions_to_scan != o.partitions_to_scan) {
    return false;
  }
  return relation.oid == o.relation.oid && relation.store == o.relation.store;
}

bool ScanBindData::HasPushdowns() const noexcept {
  return search.filter || search.index_only || !search.duals.empty() ||
         !search.deferred.empty() || !search.filter_scorers.empty() ||
         !search.row_filters.empty() || score.text || score.vector ||
         score.HasTopK() || score.top_offset_expr || score.top_offset != 0 ||
         score.top_n_consumed || score.order ||
         score.static_floor != std::numeric_limits<float>::lowest() ||
         offsets.Active() || ts_dict.Active() || plan_cache.deferred;
}

bool ScanBindData::ReadsParametersAtExecution() const {
  return !plan_cache.declined_parameter && !ts_dict.Active() &&
         !offsets.Active();
}

search::ReadView ScanBindData::Read(duckdb::ClientContext& context) const {
  return context.Transaction().Writes().Read(context, *relation.store);
}

duckdb::idx_t ScanColumnOfStorage(const ScanBindData& bind,
                                  duckdb::idx_t storage_index) {
  if (!bind.relation.table) {
    return storage_index;
  }
  const auto& columns = bind.relation.table->columns;
  for (duckdb::idx_t i = 0, in_row = 0; i < columns.size(); ++i) {
    if (columns[i].content == catalog::Column::Content::Virtual) {
      continue;
    }
    if (in_row++ == storage_index) {
      return i;
    }
  }
  return storage_index;
}

std::string_view ScanBindData::ColumnNameById(ColumnId col_id) const {
  if (view) {
    const auto idx = static_cast<size_t>(col_id);
    const auto& names = view->column_names;
    return idx < names.size() ? std::string_view{names[idx]}
                              : std::string_view{};
  }
  const auto* column = FindColumn(*relation.table, col_id);
  return column ? std::string_view{column->name} : std::string_view{};
}

duckdb::LogicalType ScanBindData::ColumnTypeById(ColumnId col_id) const {
  if (view) {
    const auto idx = static_cast<size_t>(col_id);
    return idx < columns.types.size() ? columns.types[idx]
                                      : duckdb::LogicalType::INVALID;
  }
  const auto* column = FindColumn(*relation.table, col_id);
  if (!column) {
    column = FindColumn(*relation.table, relation.config->ColumnOf(col_id));
  }
  return column ? column->type : duckdb::LogicalType::INVALID;
}

std::string ScanBindData::DisplayColumnName(ColumnId col_id) const {
  auto name = ColumnNameById(col_id);
  if (name.empty()) {
    name = ColumnNameById(relation.config->ColumnOf(col_id));
  }
  if (name.empty()) {
    name = relation.config->ExpressionText(col_id);
  }
  return name.empty() ? absl::StrCat("col", col_id) : std::string{name};
}

bool ScanBindData::IsColumnNotNull(ColumnId col_id) const {
  if (view) {
    return false;
  }
  const auto* column = FindColumn(*relation.table, col_id);
  return column && IsNotNull(*relation.table, column->oid);
}

bool ScanBindData::IsPointRead() const {
  return PinsKeyValue(*this, KeyKinds::All);
}

std::unique_ptr<duckdb::NodeStatistics> ScanBindData::Cardinality(
  duckdb::ClientContext& context) const {
  if (ts_dict.Active()) {
    return TsDictEstimation(context, *this);
  }
  if (PinsKeyValue(*this, KeyKinds::Unique)) {
    return std::make_unique<duckdb::NodeStatistics>(1, 1);
  }
  const auto live = Read(context).version->LiveDocs();
  const auto* filter = search.filter.get();
  const auto estimate =
    filter ? EstimateFilterMatchCount(*filter, live,
                                      KeyTermFields(*this, KeyKinds::Unique))
           : live;
  if (IsPointRead()) {
    return std::make_unique<duckdb::NodeStatistics>(estimate);
  }
  return std::make_unique<duckdb::NodeStatistics>(estimate, live);
}

bool LooksUpByPk(const ScanBindData& bind) {
  return bind.view && bind.view->fast_path &&
         bind.relation.config->pk == search::PkColumnKind::Has;
}

std::optional<duckdb::LogicalType> GeneratedPkTypeOf(const ScanBindData& bind) {
  if (!LooksUpByPk(bind)) {
    return std::nullopt;
  }
  return bind.view->fast_path->GeneratedPkType();
}

std::optional<PkSpec> ViewPkSpecOf(const ScanBindData& bind) {
  if (!LooksUpByPk(bind)) {
    return std::nullopt;
  }
  return bind.view->fast_path->pk_spec;
}

bool RowsOnlySegment(const irs::SegmentView& segment) {
  return segment.FieldIds().empty();
}

std::optional<uint64_t> UniqueMatchBound(const ScanBindData& scan,
                                         const irs::Filter& filter) {
  return UniqueMatches(filter, KeyTermFields(scan, KeyKinds::Unique));
}

std::optional<uint64_t> UniqueColumnBound(const ScanBindData& scan,
                                          ColumnId column,
                                          const duckdb::Expression& filter) {
  if (!scan.relation.OnTable()) {
    return std::nullopt;
  }
  const auto& table = *scan.relation.table;
  const auto* found = FindColumn(table, column);
  if (!found ||
      absl::c_none_of(table.constraints, [&](const catalog::Constraint& key) {
        return key.IsKey() && key.columns.size() == 1 &&
               key.columns.front() == found->oid;
      })) {
    return std::nullopt;
  }
  return KeyValueCount(filter);
}

DeferredBuild BuildDeferredFilter(duckdb::ClientContext& context,
                                  const ScanBindData& scan,
                                  const search::StoreVersion& reader) {
  SDB_ASSERT(scan.plan_cache.deferred);
  const auto& claim = *scan.plan_cache.deferred;
  const auto bound = [&](const std::shared_ptr<const duckdb::Expression>& e) {
    return optimizer::NormalizeClaimShape(
      context,
      optimizer::SubstituteParameters(e->Copy(), /*with_values=*/true));
  };
  DeferredBuild out;
  std::vector<std::unique_ptr<duckdb::Expression>> conjuncts;
  std::vector<std::unique_ptr<duckdb::Expression>> index_only;
  conjuncts.reserve(claim.conjuncts.size());
  const bool keeps_columns =
    scan.KeepsColumnForms() || scan.ReadsRowsOnlySegments();
  const auto keep_column_form = [&](const duckdb::Expression& conjunct) {
    auto form = optimizer::RowFormOf(conjunct);
    if (!form) {
      return false;
    }
    DeferredRowFilter row;
    for (const auto* ref : form->columns) {
      const auto it = claim.columns->find(MakeBindingKey(ref->Binding()));
      if (it == claim.columns->end() || !it->second.column_stored) {
        return false;
      }
      row.columns.push_back(it->second.column);
      row.types.push_back(ref->GetReturnType());
    }
    row.filter =
      std::make_unique<duckdb::ExpressionFilter>(std::move(form->expr));
    out.dual_filters.push_back(std::move(row));
    return true;
  };
  const auto to_index = [&](std::unique_ptr<duckdb::Expression> conjunct) {
    if (keeps_columns && !keep_column_form(*conjunct)) {
      index_only.push_back(conjunct->Copy());
    }
    conjuncts.push_back(std::move(conjunct));
  };
  for (const auto& e : claim.conjuncts) {
    to_index(bound(e));
  }
  SDB_ASSERT(!conjuncts.empty());
  const ColumnGetter getter = [&](const duckdb::BoundColumnRefExpression& ref)
    -> std::optional<SearchColumnInfo> {
    const auto it = claim.columns->find(MakeBindingKey(ref.Binding()));
    if (it == claim.columns->end()) {
      return std::nullopt;
    }
    return optimizer::ResolveSearchColumnById(
      scan, context, it->second.column, it->second.column_stored);
  };
  const ExpressionGetter expr_getter =
    [](const duckdb::Expression&) -> std::optional<SearchColumnInfo> {
    return std::nullopt;
  };
  auto root = std::make_unique<irs::BooleanFilter>();
  FilterScorers scorers;
  const auto status =
    MakeSearchFilter(*root, conjuncts, getter, context, expr_getter, &scorers);
  if (!status.ok()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(status.message()));
  }
  irs::Filter::ptr filter = std::move(root);
  EnsureIncludeSides(*filter);
  const auto scorer =
    scan.score.text ? search::MakeScorer(*scan.score.text) : nullptr;
  irs::OptimizeContext ctx{.scored = static_cast<bool>(scan.score.text),
                           .scorer = scorer.get()};
  ctx.analyzed_fields.insert(claim.analyzed_fields.begin(),
                             claim.analyzed_fields.end());
  irs::Deferral deferral{.segments = reader.Segments()};
  if (scan.DefersChecks()) {
    ctx.deferral = &deferral;
  }
  irs::Optimize(filter, ctx);
  out.filter = std::shared_ptr<const irs::Filter>{std::move(filter)};
  out.scorers = std::move(scorers);
  out.checks = MakeChecks(std::move(deferral));
  if (!out.dual_filters.empty() && !index_only.empty()) {
    auto rest = std::make_unique<irs::BooleanFilter>();
    FilterScorers rest_scorers;
    const auto rest_status = MakeSearchFilter(
      *rest, index_only, getter, context, expr_getter, &rest_scorers);
    SDB_ENSURE(rest_status.ok(), rest_status.message());
    irs::Filter::ptr rest_filter = std::move(rest);
    EnsureIncludeSides(*rest_filter);
    irs::Optimize(rest_filter,
                  {.scored = false, .analyzed_fields = ctx.analyzed_fields});
    out.index_only = std::move(rest_filter);
  }
  return out;
}

irs::Filter::ptr MakeVectorFilter(const VectorScorerOptions& vs,
                                  std::shared_ptr<const irs::Filter> inner,
                                  float radius,
                                  std::shared_ptr<const irs::Filter> index_part,
                                  bool has_column_part) {
  if (vs.exact) {
    auto f = std::make_unique<irs::ByVectorExact>();
    *f->mutable_field_id() = vs.field_id;
    auto* o = f->mutable_options();
    o->query = vs.query_vector;
    o->ann_id = vs.ann_id;
    o->metric = vs.metric;
    o->radius = radius;
    o->inclusive = vs.radius_inclusive;
    o->inner = std::move(inner);
    o->index_part = std::move(index_part);
    o->has_column_part = has_column_part;
    return f;
  }
  if (vs.radius != std::numeric_limits<float>::max()) {
    auto f = MakeAnnFilter<irs::ByRadius>(
      vs, std::move(inner), std::move(index_part), has_column_part);
    auto* o = f->mutable_options();
    o->radius = radius;
    o->inclusive = vs.radius_inclusive;
    return f;
  }
  auto f = MakeAnnFilter<irs::ByVectorSimilarity>(
    vs, std::move(inner), std::move(index_part), has_column_part);
  auto* o = f->mutable_options();
  o->nprobe = vs.nprobe;
  o->min_search_fanout = vs.min_search_fanout;
  o->max_search_fanout = vs.max_search_fanout;
  o->ef_search = vs.ef_search;
  o->min_ef = vs.min_ef;
  o->top_k = vs.top_k;
  o->posting_size = vs.posting_size;
  o->rescore_width = vs.rescore_all || vs.top_k == 0 ? 0.f : vs.rescore_width;
  o->hnsw_filter_mode = vs.hnsw_filter_mode;
  o->hnsw_column_filter = vs.hnsw_column_filter;
  return f;
}

bool IsSereneDBScan(const duckdb::LogicalGet& get) {
  return get.function.function == &IResearchScanFunction;
}

void ShareScanPayloads(const duckdb::PhysicalOperator& write_input) {
  for (const auto& source : write_input.GetSources()) {
    if (source.get().type != duckdb::PhysicalOperatorType::TABLE_SCAN) {
      continue;
    }
    const auto& scan = source.get().Cast<duckdb::PhysicalTableScan>();
    if (scan.function.function != &IResearchScanFunction) {
      continue;
    }
    scan.bind_data->Cast<ScanBindData>().share_payloads = true;
  }
}

}  // namespace sdb::connector
