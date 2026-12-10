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
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/execution/operator/scan/physical_table_scan.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/parser/constraints/not_null_constraint.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/boolean_rules.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/filters/vector_exact_filter.hpp>
#include <iresearch/search/filters/vector_radius_filter.hpp>
#include <iresearch/search/filters/vector_similarity_filter.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <magic_enum/magic_enum.hpp>
#include <ranges>

#include "catalog/base_catalog.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "connector/optimizer/iresearch_plan.h"
#include "connector/scan/deferred_check.h"
#include "connector/scan/scan_function.h"
#include "connector/search_filter_builder.hpp"
#include "pg/connection_context.h"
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

bool OfKinds(const search::KeySpec& spec, KeyKinds kinds) {
  return catalog::IsSingleColumnKey(spec.key) &&
         (kinds == KeyKinds::All ||
          (spec.kind == search::KeyKind::Unique && !spec.deferred));
}

FieldSet KeyTermFields(const ScanBindData& bind, KeyKinds kinds) {
  FieldSet fields;
  if (!bind.relation.IsSearchTable() || !bind.relation.inverted_config) {
    return fields;
  }
  const auto& config = bind.relation.ScannedIndex();
  for (const auto& spec :
       bind.relation.table_entry->Cast<catalog::SearchTableEntry>()
         .KeySpecs()) {
    if (!OfKinds(spec, kinds)) {
      continue;
    }
    fields.insert(spec.key.field);
    const auto column = spec.key.columns.front();
    const auto type = bind.ColumnTypeById(column).id();
    const auto term = config.TermField(column);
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
  return absl::c_any_of(
    bind.relation.table_entry->Cast<catalog::SearchTableEntry>().KeySpecs(),
    [&](const search::KeySpec& spec) {
      return OfKinds(spec, kinds) && spec.key.columns.front() == column;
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
  if (!bind.relation.IsSearchTable() || bind.view || bind.score.vector ||
      bind.score.HasTopK() || bind.ts_dict.Active() || bind.offsets.Active()) {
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

duckdb::unique_ptr<duckdb::NodeStatistics> TsDictEstimation(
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
  return duckdb::make_uniq<duckdb::NodeStatistics>(estimate);
}

const duckdb::ColumnDefinition* FindColumnById(
  const duckdb::TableCatalogEntry& entry, ColumnId col_id) {
  for (const auto& column : entry.GetColumns().Logical()) {
    if (TableColumnId(column) == col_id) {
      return &column;
    }
  }
  return nullptr;
}

duckdb::unique_ptr<ScanBindData> MakeTableScanBindData(
  duckdb::TableCatalogEntry& table, ScanEntryKind kind,
  std::string lookup_label) {
  auto data = duckdb::make_uniq<ScanBindData>();
  data->relation.table_entry = &table;
  data->relation.kind = kind;
  data->lookup.label = std::move(lookup_label);
  for (const auto& column : table.GetColumns().Logical()) {
    data->columns.ids.emplace_back(TableColumnId(column));
    data->columns.types.emplace_back(column.Type());
  }
  return data;
}

duckdb::unique_ptr<ScanBindData> MakeViewScanBindData(
  duckdb::ClientContext& context, duckdb::ViewCatalogEntry& view,
  const duckdb::case_insensitive_map_t<duckdb::Value>& index_options) {
  auto view_info = view.GetInfo();
  const auto& view_base = view_info->Cast<duckdb::CreateViewInfo>();
  auto data = duckdb::make_uniq<ScanBindData>();
  auto& spec = data->view.emplace();
  spec.id = view.oid;
  spec.name = view.name.GetIdentifierName();
  data->relation.kind = ScanEntryKind::InvertedIndex;
  spec.fast_path = ResolveViewFastPath(context, view.ParentCatalog(), view_base,
                                       view.BindsAsOwner(),
                                       catalog::ParseKeyColumns(index_options));
  data->lookup.supports_filters = false;
  if (spec.fast_path) {
    data->lookup.label = FormatLookupLabel(*spec.fast_path);
    data->lookup.supports_filters = spec.fast_path->supports_filters;
  } else {
    data->lookup.label = "view";
  }
  for (duckdb::idx_t i = 0; i < view_base.names.size(); ++i) {
    data->columns.ids.emplace_back(i);
    data->columns.types.emplace_back(view_base.types[i]);
    spec.column_names.emplace_back(view_base.names[i].GetIdentifierName());
  }
  return data;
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
  const auto z = GetDoubleSetting(context, "sdb_ann_rescore_width");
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

duckdb::unique_ptr<ScanBindData> BindIndexScan(
  duckdb::ClientContext& context, const catalog::InvertedIndexEntry& entry) {
  auto host = entry.GetRelation(entry.catalog.GetCatalogTransaction(context));
  if (!host) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_TABLE),
      ERR_MSG("relation \"", entry.GetTableName().GetIdentifierName(),
              "\" does not exist"));
  }
  auto& relation = *host;
  const auto* search_table =
    dynamic_cast<const catalog::SearchTableEntry*>(&relation);
  auto data =
    relation.type == duckdb::CatalogType::VIEW_ENTRY
      ? MakeViewScanBindData(context, relation.Cast<duckdb::ViewCatalogEntry>(),
                             entry.options)
      : MakeTableScanBindData(relation.Cast<duckdb::TableCatalogEntry>(),
                              search_table ? ScanEntryKind::SearchTableIndex
                                           : ScanEntryKind::InvertedIndex,
                              search_table ? "search" : "table");
  data->relation.inverted_index = &entry;
  data->relation.inverted_config = entry.Config();
  if (search_table) {
    const auto config =
      ConnectionContext::Get(context).Transaction().ScanConfig(
        context, *search_table->Storage());
    if (!absl::c_all_of(entry.Config()->fields, [&](const auto& field) {
          return config->fields.contains(field.first);
        })) {
      search::ThrowConcurrentUpdate();
    }
  }
  data->relation.row_group_size =
    search_table ? search_table->Storage()->Config()->row_group_size
                 : entry.Config()->row_group_size;
  data->score.prune = search_table ? search_table->Storage()->TopKScorer()
                                   : entry.Config()->top_k_scorer;
  return data;
}

duckdb::unique_ptr<ScanBindData> BindSearchTable(
  duckdb::ClientContext& context, catalog::SearchTableEntry& entry) {
  auto data =
    MakeTableScanBindData(entry, ScanEntryKind::SearchTable, "search");
  data->score.prune = entry.Storage()->TopKScorer();
  data->relation.inverted_config =
    ConnectionContext::Get(context).Transaction().ScanConfig(context,
                                                             *entry.Storage());
  data->relation.row_group_size =
    data->relation.inverted_config->row_group_size;
  return data;
}

}  // namespace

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
    const auto n = GetSignedIntSetting(context, name);
    return n < 0 ? 0 : static_cast<uint32_t>(n);
  };
  const auto mode = [&]<typename E>(std::string_view name, E fallback) {
    static constexpr auto kNames = magic_enum::enum_names<E>();
    const auto i = GetEnumSetting(context, name, kNames);
    return i < kNames.size() ? static_cast<E>(i) : fallback;
  };
  vs.nprobe = count("sdb_ivf_search_nprobe");
  vs.min_search_fanout = count("sdb_ivf_min_search_fanout");
  vs.max_search_fanout = count("sdb_ivf_max_search_fanout");
  vs.ef_search = count("sdb_hnsw_ef_search");
  vs.hnsw_filter_mode = mode("sdb_hnsw_filter_mode", irs::HnswFilterMode::Auto);
  vs.hnsw_column_filter =
    mode("sdb_hnsw_column_filter", irs::HnswColumnFilter::Auto);
  vs.exact = GetBoolSetting(context, "sdb_ann_force_exact");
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
  if (view) {
    return view->id == o.view->id;
  }
  return relation.table_entry.get() == o.relation.table_entry.get();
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

search::Store& ScanBindData::Storage() const {
  if (relation.kind == ScanEntryKind::InvertedIndex) {
    return *relation.inverted_index->Storage();
  }
  return *relation.table_entry->Cast<catalog::SearchTableEntry>().Storage();
}

search::ReadView ScanBindData::Read(duckdb::ClientContext& context) const {
  return ConnectionContext::Get(context).Transaction().SearchTxn().Read(
    context, Storage());
}

duckdb::idx_t ScanColumnOfStorage(const ScanBindData& bind,
                                  duckdb::idx_t storage_index) {
  const auto table = bind.relation.table_entry;
  if (!table || storage_index >= table->GetColumns().PhysicalColumnCount()) {
    return storage_index;
  }
  return table->GetColumns()
    .PhysicalToLogical(duckdb::PhysicalIndex{storage_index})
    .index;
}

std::string_view ScanBindData::ColumnNameById(ColumnId col_id) const {
  if (view) {
    const auto idx = static_cast<size_t>(col_id);
    const auto& names = view->column_names;
    return idx < names.size() ? std::string_view{names[idx]}
                              : std::string_view{};
  }
  const auto* column = FindColumnById(*relation.table_entry, col_id);
  return column ? column->Name().GetIdentifierName() : std::string_view{};
}

duckdb::LogicalType ScanBindData::ColumnTypeById(ColumnId col_id) const {
  if (view) {
    const auto idx = static_cast<size_t>(col_id);
    return idx < columns.types.size() ? columns.types[idx]
                                      : duckdb::LogicalType::INVALID;
  }
  const auto* column = FindColumnById(*relation.table_entry, col_id);
  if (!column && relation.inverted_config) {
    column = FindColumnById(*relation.table_entry,
                            relation.inverted_config->ColumnOf(col_id));
  }
  return column ? column->Type() : duckdb::LogicalType::INVALID;
}

std::string ScanBindData::DisplayColumnName(ColumnId col_id) const {
  auto name = ColumnNameById(col_id);
  if (name.empty()) {
    name = ColumnNameById(relation.inverted_config->ColumnOf(col_id));
  }
  if (!name.empty()) {
    return std::string{name};
  }
  if (auto expr = relation.inverted_config->ExpressionText(col_id);
      !expr.empty()) {
    return expr;
  }
  return absl::StrCat("col", col_id);
}

bool ScanBindData::IsColumnNotNull(ColumnId col_id) const {
  if (view) {
    return false;
  }
  const auto* column = FindColumnById(*relation.table_entry, col_id);
  if (!column) {
    return false;
  }
  const auto index = column->Logical();
  for (const auto& constraint : relation.table_entry->GetConstraints()) {
    if (constraint->type == duckdb::ConstraintType::NOT_NULL &&
        constraint->Cast<duckdb::NotNullConstraint>().index == index) {
      return true;
    }
  }
  return false;
}

void ScanBindData::IterateColumns(const ColumnVisitor& cb) const {
  if (view) {
    const auto& names = view->column_names;
    for (size_t i = 0; i < names.size(); ++i) {
      cb(static_cast<ColumnId>(i), columns.types[i]);
    }
    return;
  }
  for (const auto& column : relation.table_entry->GetColumns().Logical()) {
    cb(TableColumnId(column), column.Type());
  }
}

std::string_view ScanBindData::RelationName() const {
  if (relation.IsInvertedIndex()) {
    return relation.inverted_index->name.GetIdentifierName();
  }
  return view ? std::string_view{view->name}
              : relation.table_entry->name.GetIdentifierName();
}

bool ScanBindData::IsPointRead() const {
  return PinsKeyValue(*this, KeyKinds::All);
}

duckdb::unique_ptr<duckdb::NodeStatistics> ScanBindData::Cardinality(
  duckdb::ClientContext& context) const {
  if (ts_dict.Active()) {
    return TsDictEstimation(context, *this);
  }
  if (PinsKeyValue(*this, KeyKinds::Unique)) {
    return duckdb::make_uniq<duckdb::NodeStatistics>(1, 1);
  }
  const auto live = Read(context).version->LiveDocs();
  const auto* filter = search.filter.get();
  const auto estimate =
    filter ? EstimateFilterMatchCount(*filter, live,
                                      KeyTermFields(*this, KeyKinds::Unique))
           : live;
  if (IsPointRead()) {
    return duckdb::make_uniq<duckdb::NodeStatistics>(estimate);
  }
  return duckdb::make_uniq<duckdb::NodeStatistics>(estimate, live);
}

duckdb::unique_ptr<duckdb::FunctionData> ScanBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  duckdb::vector<duckdb::LogicalType>& return_types,
  duckdb::vector<duckdb::Identifier>& names) {
  SDB_IF_FAILURE("connector::ScanBind") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  duckdb::vector<duckdb::Identifier> path;
  for (const auto& part : input.inputs) {
    path.emplace_back(part.GetValue<std::string>());
  }
  const auto qualified = duckdb::QualifiedName::FromPath(std::move(path));
  const duckdb::EntryLookupInfo lookup{duckdb::CatalogType::INDEX_ENTRY,
                                       qualified};
  duckdb::CatalogEntryRetriever own_retriever{context};
  auto& retriever =
    input.binder ? input.binder->EntryRetriever() : own_retriever;
  auto found = retriever.GetEntry(duckdb::AclMode::NoRights, lookup,
                                  duckdb::OnEntryNotFound::RETURN_NULL);
  if (!found || found->type != duckdb::CatalogType::INDEX_ENTRY ||
      !catalog::IsInvertedIndex(found->Cast<duckdb::IndexCatalogEntry>())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                    ERR_MSG("relation \"", qualified.Name().GetIdentifierName(),
                            "\" does not exist"));
  }
  auto& index = found->Cast<duckdb::IndexCatalogEntry>();
  if (input.binder) {
    auto& properties = input.binder->GetStatementProperties();
    properties.RegisterDBRead(index.ParentCatalog(), context);
    properties.RegisterDataRead(index, context, input.table_index);
  }
  const auto& role =
    input.binder ? input.binder->CheckAs() : duckdb::Role(context);
  if (auto host =
        index.GetRelation(index.catalog.GetCatalogTransaction(context));
      host && host->type == duckdb::CatalogType::VIEW_ENTRY) {
    duckdb::Check<duckdb::AclMode::Select>(context, role, *host).Require();
  }
  auto data = BindIndexScan(
    context, irs::utils::downCast<catalog::InvertedIndexEntry>(index));
  data->IterateColumns([&](ColumnId id, const duckdb::LogicalType& type) {
    return_types.emplace_back(type);
    names.emplace_back(data->ColumnNameById(id));
  });
  return data;
}

duckdb::unique_ptr<ScanBindData> RebindScan(duckdb::ClientContext& context,
                                            const duckdb::Identifier& catalog,
                                            duckdb::idx_t oid,
                                            ScanEntryKind kind) {
  auto& base =
    duckdb::Catalog::GetCatalog(context, catalog).Cast<catalog::BaseCatalog>();
  auto entry = base.LookupOid(base.GetCatalogTransaction(context), oid);
  if (!entry) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                    ERR_MSG("relation with OID ", oid, " does not exist"));
  }
  if (kind == ScanEntryKind::SearchTable) {
    return BindSearchTable(context, entry->Cast<catalog::SearchTableEntry>());
  }
  return BindIndexScan(
    context, irs::utils::downCast<catalog::InvertedIndexEntry>(*entry));
}

duckdb::TableFunction BindSearchTableScan(
  duckdb::ClientContext& context, catalog::SearchTableEntry& entry,
  duckdb::unique_ptr<duckdb::FunctionData>& bind_data) {
  SDB_IF_FAILURE("connector::ScanBind") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  bind_data = BindSearchTable(context, entry);
  return CreateIResearchScanFunction();
}

bool LooksUpByPk(const ScanBindData& bind) {
  return bind.relation.kind == ScanEntryKind::InvertedIndex &&
         bind.relation.ScannedIndex().pk == catalog::PkColumnKind::Has &&
         (!bind.view || bind.view->fast_path);
}

std::optional<duckdb::LogicalType> GeneratedPkTypeOf(const ScanBindData& bind) {
  if (!LooksUpByPk(bind)) {
    return std::nullopt;
  }
  if (bind.view) {
    return bind.view->fast_path->GeneratedPkType();
  }
  return duckdb::LogicalType::ROW_TYPE;
}

std::optional<PkSpec> ViewPkSpecOf(const ScanBindData& bind) {
  if (bind.view &&
      bind.relation.inverted_config->pk == catalog::PkColumnKind::Has) {
    if (const auto& fp = bind.view->fast_path) {
      return fp->pk_spec;
    }
  }
  return std::nullopt;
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
  if (!scan.relation.IsSearchTable() ||
      absl::c_none_of(
        scan.relation.table_entry->Cast<catalog::SearchTableEntry>().KeySpecs(),
        [&](const auto& spec) {
          return spec.kind == search::KeyKind::Unique &&
                 catalog::IsSingleColumnKey(spec.key) &&
                 spec.key.columns.front() == column;
        })) {
    return std::nullopt;
  }
  return KeyValueCount(filter);
}

namespace {

bool AddGroupField(irs::ClauseGroups& groups, irs::field_id field,
                   uint8_t group) {
  const auto known = irs::GroupOf(groups, field);
  if (known == irs::ClauseGroups::kNone) {
    groups.fields.push_back({field, group});
    return true;
  }
  return known == group;
}

bool TakeGroupClause(irs::BooleanFilter& root, irs::ClauseGroups& groups,
                     irs::Filter::ptr filter, irs::Occur occur, uint8_t group) {
  if (filter->type() == irs::Type<irs::All>::id() &&
      occur == irs::Occur::Must) {
    return true;
  }
  if (filter->type() == irs::Type<irs::ByTerm>::id()) {
    if (!AddGroupField(groups,
                       irs::utils::downCast<irs::ByTerm>(*filter).field_id(),
                       group)) {
      return false;
    }
  } else {
    (occur == irs::Occur::Must ? groups.must : groups.must_not)
      .push_back(group);
  }
  root.Add(std::move(filter), occur);
  return true;
}

}  // namespace

std::optional<GroupedClaim> GroupClaim(
  std::span<const ClaimedColumns> conjuncts,
  absl::FunctionRef<std::unique_ptr<irs::BooleanFilter>(size_t)> make,
  const irs::OptimizeContext& optimize) {
  std::vector<size_t> parent(conjuncts.size());
  for (size_t i = 0; i != parent.size(); ++i) {
    parent[i] = i;
  }
  const auto find = [&](size_t i) {
    while (parent[i] != i) {
      parent[i] = parent[parent[i]];
      i = parent[i];
    }
    return i;
  };
  irs::containers::FlatHashMap<ColumnId, size_t> owners;
  for (size_t i = 0; i != conjuncts.size(); ++i) {
    for (const auto column : conjuncts[i].columns) {
      const auto [it, inserted] = owners.try_emplace(column, i);
      if (!inserted) {
        parent[find(i)] = find(it->second);
      }
    }
  }
  std::vector<size_t> order(conjuncts.size());
  for (size_t i = 0; i != order.size(); ++i) {
    order[i] = i;
  }
  absl::c_stable_sort(order, [&](size_t l, size_t r) {
    return conjuncts[l].key < conjuncts[r].key;
  });
  GroupedClaim out;
  out.conjunct_groups.resize(conjuncts.size());
  irs::containers::FlatHashMap<size_t, uint8_t> ids;
  for (const auto i : order) {
    const auto [it, inserted] =
      ids.try_emplace(find(i), static_cast<uint8_t>(ids.size()));
    if (ids.size() > irs::ClauseGroups::kMax) {
      return std::nullopt;
    }
    out.conjunct_groups[i] = it->second;
  }
  const auto count = static_cast<uint8_t>(ids.size());
  if (count < 2) {
    return std::nullopt;
  }
  uint64_t checkable = count == irs::ClauseGroups::kMax
                         ? ~uint64_t{0}
                         : (uint64_t{1} << count) - 1;
  for (size_t i = 0; i != conjuncts.size(); ++i) {
    if (!conjuncts[i].checkable) {
      checkable &= ~(uint64_t{1} << out.conjunct_groups[i]);
    }
  }
  if (checkable == 0) {
    return std::nullopt;
  }
  std::vector<std::unique_ptr<irs::BooleanFilter>> nodes(count);
  for (auto& node : nodes) {
    node = std::make_unique<irs::BooleanFilter>();
  }
  for (const auto i : order) {
    auto part = make(i);
    if (!part) {
      return std::nullopt;
    }
    auto& node = *nodes[out.conjunct_groups[i]];
    if (part->Transparent()) {
      part->SpliceInto(node);
    } else {
      node.Add(std::move(part), irs::Occur::Must);
    }
  }
  auto root = std::make_unique<irs::BooleanFilter>();
  auto groups = std::make_shared<irs::ClauseGroups>();
  groups->count = count;
  groups->checkable = checkable;
  for (uint8_t g = 0; g != count; ++g) {
    irs::Filter::ptr filter = std::move(nodes[g]);
    EnsureIncludeSides(*filter);
    irs::Optimize(filter, optimize);
    if (optimize.deferral) {
      out.deferred_groups.resize(optimize.deferral->filters.size(), g);
    }
    if (filter->type() == irs::Type<irs::Empty>::id()) {
      return std::nullopt;
    }
    if (filter->type() != irs::Type<irs::BooleanFilter>::id() ||
        !irs::utils::downCast<irs::BooleanFilter>(*filter).Transparent()) {
      if (!TakeGroupClause(*root, *groups, std::move(filter), irs::Occur::Must,
                           g)) {
        return std::nullopt;
      }
      continue;
    }
    auto& node = irs::utils::downCast<irs::BooleanFilter>(*filter);
    for (const auto occur : {irs::Occur::Must, irs::Occur::MustNot}) {
      auto& bucket = node.Bucket(occur);
      for (auto& term : bucket.terms) {
        if (!AddGroupField(*groups, term.field, g)) {
          return std::nullopt;
        }
        root->Add(std::move(term), occur);
      }
      for (auto& child : bucket.filters) {
        if (!TakeGroupClause(*root, *groups, std::move(child), occur, g)) {
          return std::nullopt;
        }
      }
    }
  }
  if (root->Size(irs::Occur::Must) == 0) {
    root->Add(std::make_unique<irs::All>(), irs::Occur::Must);
    groups->must.push_back(irs::ClauseGroups::kNone);
  }
  out.filter = std::move(root);
  out.groups = std::move(groups);
  return out;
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
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> conjuncts;
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> index_only;
  conjuncts.reserve(claim.conjuncts.size());
  const bool keeps_columns =
    scan.KeepsColumnForms() || scan.ReadsRowsOnlySegments();
  std::vector<ClaimedColumns> claimed;
  std::vector<size_t> dual_conjuncts;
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
      duckdb::make_uniq<duckdb::ExpressionFilter>(std::move(form->expr));
    out.dual_filters.push_back(std::move(row));
    dual_conjuncts.push_back(conjuncts.size());
    return true;
  };
  const bool groups = scan.GroupsClaimsByColumn();
  const auto to_index = [&](duckdb::unique_ptr<duckdb::Expression> conjunct) {
    auto& columns = claimed.emplace_back();
    if (groups) {
      duckdb::ExpressionIterator::VisitExpression<
        duckdb::BoundColumnRefExpression>(
        *conjunct, [&](const duckdb::BoundColumnRefExpression& ref) {
          if (const auto it =
                claim.columns->find(MakeBindingKey(ref.Binding()));
              it != claim.columns->end()) {
            columns.columns.push_back(it->second.column);
          }
        });
      columns.key = conjunct->ToString();
    }
    columns.checkable = keeps_columns && keep_column_form(*conjunct);
    if (keeps_columns && !columns.checkable) {
      index_only.push_back(conjunct->Copy());
    }
    conjuncts.push_back(std::move(conjunct));
  };
  for (const auto& e : claim.conjuncts) {
    to_index(bound(e));
  }
  SDB_ASSERT(!conjuncts.empty());
  const auto tokenizers = scan.relation.ResolveTokenizers(context);
  const ColumnGetter getter = [&](const duckdb::BoundColumnRefExpression& ref)
    -> std::optional<SearchColumnInfo> {
    const auto it = claim.columns->find(MakeBindingKey(ref.Binding()));
    if (it == claim.columns->end()) {
      return std::nullopt;
    }
    return optimizer::ResolveSearchColumnById(
      scan, tokenizers, it->second.column, it->second.column_stored);
  };
  const ExpressionGetter expr_getter =
    [](const duckdb::Expression&) -> std::optional<SearchColumnInfo> {
    return std::nullopt;
  };
  FilterScorers scorers;
  const auto scorer =
    scan.score.text ? search::MakeScorer(*scan.score.text) : nullptr;
  irs::OptimizeContext ctx{.scored = static_cast<bool>(scan.score.text),
                           .scorer = scorer.get()};
  ctx.analyzed_fields.insert(claim.analyzed_fields.begin(),
                             claim.analyzed_fields.end());
  irs::Deferral deferral{.segments = reader.Segments()};
  std::optional<GroupedClaim> grouped;
  if (groups && !out.dual_filters.empty()) {
    irs::Deferral grouped_deferral{.segments = reader.Segments()};
    auto grouped_ctx = ctx;
    if (scan.DefersChecks()) {
      grouped_ctx.deferral = &grouped_deferral;
    }
    grouped = GroupClaim(
      claimed,
      [&](size_t i) {
        return MakeConjunctFilter(conjuncts[i], getter, context, expr_getter,
                                  &scorers);
      },
      grouped_ctx);
    if (grouped) {
      deferral = std::move(grouped_deferral);
    }
  }
  if (grouped) {
    OrderDuals(out.dual_filters, dual_conjuncts, claimed, *grouped);
    out.filter = std::move(grouped->filter);
    out.groups = std::move(grouped->groups);
  } else {
    auto root = std::make_unique<irs::BooleanFilter>();
    const auto status = MakeSearchFilter(*root, conjuncts, getter, context,
                                         expr_getter, &scorers);
    if (!status.ok()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(status.message()));
    }
    irs::Filter::ptr filter = std::move(root);
    EnsureIncludeSides(*filter);
    if (scan.DefersChecks()) {
      ctx.deferral = &deferral;
    }
    irs::Optimize(filter, ctx);
    ctx.deferral = nullptr;
    out.filter = std::shared_ptr<const irs::Filter>{std::move(filter)};
  }
  out.scorers = std::move(scorers);
  out.checks =
    MakeChecks(std::move(deferral),
               grouped ? std::span<const uint8_t>{grouped->deferred_groups}
                       : std::span<const uint8_t>{});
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

void ShareScanPayloads(const duckdb::PhysicalOperator& write_input) {
  for (const auto& source : write_input.GetSources()) {
    if (source.get().type != duckdb::PhysicalOperatorType::TABLE_SCAN) {
      continue;
    }
    const auto& scan = source.get().Cast<duckdb::PhysicalTableScan>();
    if (scan.function.bind != &ScanBind) {
      continue;
    }
    scan.bind_data->Cast<ScanBindData>().share_payloads = true;
  }
}

}  // namespace sdb::connector
