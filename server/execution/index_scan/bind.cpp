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

#include "server/execution/index_scan/bind.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <cmath>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <ranges>

#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/all.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/rules/boolean.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/filters/vector_exact.hpp"
#include "iresearch/search/filters/vector_radius.hpp"
#include "iresearch/search/filters/vector_similarity.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/ordered_bytes.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/index_scan/deferred_check.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/optimizer/search/filter_builder.hpp"
#include "server/optimizer/search/plan.hpp"
#include "server/optimizer/search/scorer_options.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/inet_terms.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {
namespace {

using FieldSet = irs::containers::FlatHashSet<irs::field_id>;

enum class KeyKinds : uint8_t {
  Unique,
  All,
};

bool OfKinds(const search::KeySpec& spec, KeyKinds kinds) {
  return spec.key.HoldsOneColumn() &&
         (kinds == KeyKinds::All || (spec.kind == search::KeyKind::Unique &&
                                     !duckdb::IsDeferrable(spec.check_mode)));
}

struct KeyTerms {
  bool IsKey(irs::field_id field, irs::DictRef dict,
             irs::bytes_view term) const {
    return dict.member != irs::DictMember::Nulls &&
           (fields.contains(field) ||
            (inet_fields.contains(field) && inet_terms::IsExact(term)));
  }

  FieldSet fields;
  FieldSet inet_fields;
};

KeyTerms KeyTermsOf(const ScanBindData& bind, KeyKinds kinds) {
  KeyTerms terms;
  if (!bind.relation.OnTable()) {
    return terms;
  }
  const auto& config = *bind.relation.config;
  for (const auto& spec : bind.relation.layout->Committed().keys) {
    if (!OfKinds(spec, kinds)) {
      continue;
    }
    terms.fields.insert(spec.key.field);
    const auto& type = spec.types.front();
    const auto term = config.TermField(spec.key.columns.front());
    const auto* entry = config.LookupField(term).entry;
    if (entry && entry->IsTermDict() && !entry->HasJsonLeafFields() &&
        (!entry->HasTextDictionary() || entry->is_keyword) &&
        type.id() != duckdb::LogicalTypeId::LIST &&
        type.id() != duckdb::LogicalTypeId::ARRAY) {
      auto& fields =
        irs::pg::IsInetOrCidr(type) ? terms.inet_fields : terms.fields;
      fields.insert(term);
    }
  }
  return terms;
}

std::optional<uint64_t> KeyValueCount(const duckdb::Expression& filter) {
  switch (filter.GetExpressionType()) {
    case duckdb::ExpressionType::COMPARE_EQUAL: {
      auto type = duckdb::ExpressionType::INVALID;
      if (!duckdb::BoundComparisonExpression::IsComparison(filter) ||
          !duckdb::ExpressionFilter::TryGetColumnConstantComparison(
            irs::utils::downCast<duckdb::BoundFunctionExpression>(filter),
            type)) {
        return std::nullopt;
      }
      return 1;
    }
    case duckdb::ExpressionType::CONJUNCTION_AND: {
      std::optional<uint64_t> bound;
      for (const auto& child :
           irs::utils::downCast<duckdb::BoundConjunctionExpression>(filter)
             .GetChildren()) {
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

std::optional<uint64_t> UniqueMatches(
  const irs::Filter& filter, const KeyTerms& unique,
  uint64_t limit = std::numeric_limits<uint64_t>::max()) {
  if (filter.type() == irs::Type<irs::ByTerm>::id()) {
    const auto& term = irs::utils::downCast<irs::ByTerm>(filter);
    if (unique.IsKey(term.field_id(), term.dict(), term.options().term)) {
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
    if (unique.IsKey(term.field, term.dict, term.term)) {
      tighten(1);
    }
  }
  for (const auto& child : node.Filters(irs::Occur::Must)) {
    if (const auto rows = UniqueMatches(*child, unique, limit)) {
      tighten(*rows);
    }
  }
  if (bound || node.Size(irs::Occur::Must) != 0 ||
      node.Size(irs::Occur::Should) == 0 ||
      node.Size(irs::Occur::Should) > limit) {
    return bound;
  }
  SDB_ASSERT(node.MinShouldMatch() != 0);
  uint64_t rows = 0;
  for (const auto& term : node.Terms(irs::Occur::Should)) {
    if (!unique.IsKey(term.field, term.dict, term.term)) {
      return std::nullopt;
    }
    ++rows;
  }
  for (const auto& child : node.Filters(irs::Occur::Should)) {
    const auto child_rows = UniqueMatches(*child, unique, limit);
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
    bind.relation.layout->Committed().keys, [&](const search::KeySpec& spec) {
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
        irs::utils::downCast<duckdb::BoundFunctionExpression>(*conjunct);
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
        irs::utils::downCast<duckdb::BoundColumnRefExpression>(column)
          .Binding()));
      return it != claim.columns->end() &&
             IsSingleColumnKey(bind, it->second.column, kinds);
    });
}

bool PinsKeyValue(const ScanBindData& bind, KeyKinds kinds) {
  if (bind.plan_cache.deferred) {
    return PinsKey(bind, *bind.plan_cache.deferred, kinds);
  }
  if (!bind.search.filter) {
    return false;
  }
  const auto bound =
    UniqueMatches(*bind.search.filter, KeyTermsOf(bind, kinds), 1);
  return bound && *bound <= 1;
}

uint64_t EstimateFilterMatchCount(const irs::Filter& filter, uint64_t live_docs,
                                  const KeyTerms& unique) {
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

void SetTable(ScanBindData& data, const catalog::Object& object,
              ScanKind kind) {
  const auto& table = object.As<catalog::TableDefinition>();
  auto& relation = data.relation;
  relation.oid = object.header.oid;
  relation.table = &table;
  relation.planned_table = &object;
  relation.kind = kind;
  data.lookup.label = "search";
  data.score.prune = relation.layout->CommittedConfig()->top_k_scorer;
  data.columns.ids.reserve(table.columns.size());
  data.columns.types.reserve(table.columns.size());
  for (const auto& column : table.columns) {
    data.columns.ids.emplace_back(column.storage);
    data.columns.types.emplace_back(column.type);
  }
}

void SetView(duckdb::ClientContext& context, ScanBindData& data,
             const catalog::Object& object, const catalog::Object& index) {
  const auto& view = object.As<catalog::ViewDefinition>();
  auto& relation = data.relation;
  relation.oid = object.header.oid;
  relation.kind = ScanKind::ViewIndex;
  data.score.prune = relation.config->top_k_scorer;
  auto& spec = data.view.emplace();
  const auto& definition = index.As<catalog::IndexDefinition>();
  spec.fast_path = ResolveViewFastPath(context, view, definition.options,
                                       definition.form->remote_key);
  data.lookup.supports_filters =
    spec.fast_path && spec.fast_path->supports_filters;
  data.lookup.label =
    spec.fast_path ? FormatLookupLabel(*spec.fast_path) : "view";
  data.columns.ids.reserve(view.columns.size());
  data.columns.types.reserve(view.columns.size());
  irs::containers::ReserveMore(spec.column_names, view.columns.size());
  for (const auto& column : view.columns) {
    data.columns.ids.push_back(static_cast<ColumnId>(data.columns.ids.size()));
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
  const auto z =
    duckdb::Settings::Get<duckdb::SdbAnnRescoreWidthSetting>(context);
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
                                       const catalog::LocalRelation& local) {
  SDB_IF_FAILURE("connector::ScanBind") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  const auto& relation = *local.object;
  auto data = std::make_unique<ScanBindData>();
  auto& spec = data->relation;
  spec.scanned = relation.header.oid;
  spec.name = relation.header.name;
  spec.temporary =
    local.version == &ConnectionContext::Get(context).View().Session();
  spec.directory = local.directory;
  auto& writes = ConnectionContext::Get(context).Transaction().Writes();
  const auto set_store = [&](const catalog::Object& holder,
                             catalog::Oid index) {
    auto& store = holder.RunningAs<search::Store>();
    spec.store = &store;
    spec.layout = writes.LayoutToRead(context, store);
    spec.config = spec.layout->CommittedConfig(index);
    spec.row_group_size = spec.layout->Options().row_group_size;
  };
  const bool table = relation.header.kind == catalog::Kind::Table;
  const auto& host =
    table ? relation : *local.version->Find(relation.header.parent);
  if (auto* uses = ConnectionContext::Get(context).Uses();
      uses && !local.directory) {
    uses->NoteList(ConnectionContext::Get(context).View(), host.header.oid,
                   catalog::Kind::Index);
  }
  if (table) {
    set_store(relation, 0);
    SetTable(*data, relation, ScanKind::Table);
    return data;
  }
  spec.index = &relation.As<catalog::IndexDefinition>();
  if (host.header.kind == catalog::Kind::View) {
    set_store(relation, 0);
    SetView(context, *data, host, relation);
    return data;
  }
  set_store(host, relation.header.oid);
  if (!spec.config) {
    catalog::ThrowConcurrentUpdate();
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
  using duckdb::Settings;
  const auto known = [](int32_t count) {
    return static_cast<uint32_t>(std::max(count, 0));
  };
  vs.nprobe = known(Settings::Get<duckdb::SdbIvfSearchNprobeSetting>(context));
  vs.min_search_fanout =
    known(Settings::Get<duckdb::SdbIvfMinSearchFanoutSetting>(context));
  vs.max_search_fanout =
    known(Settings::Get<duckdb::SdbIvfMaxSearchFanoutSetting>(context));
  vs.ef_search = known(Settings::Get<duckdb::SdbHnswEfSearchSetting>(context));
  vs.hnsw_filter_mode =
    Settings::Get<duckdb::SdbHnswFilterModeSetting>(context);
  vs.hnsw_column_filter =
    Settings::Get<duckdb::SdbHnswColumnFilterSetting>(context);
  vs.exact = Settings::Get<duckdb::SdbAnnForceExactSetting>(context);
  vs.rescore_width = AnnRescoreWidth(context, vs);
  vs.maxsim_overfetch =
    Settings::Get<duckdb::SdbMaxsimOverfetchSetting>(context);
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
  const auto& o = irs::utils::downCast<ScanBindData>(other);
  if (view.has_value() != o.view.has_value()) {
    return false;
  }
  if (columns.ids != o.columns.ids || columns.pushed != o.columns.pushed ||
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
  return ConnectionContext::Get(context).Transaction().Writes().Read(
    context, *relation.store);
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

std::optional<size_t> ScanBindData::ViewColumnOf(ColumnId col_id) const {
  return col_id < view->column_names.size() ? std::optional{col_id}
                                            : std::nullopt;
}

std::string_view ScanBindData::ColumnNameById(ColumnId col_id) const {
  if (view) {
    const auto position = ViewColumnOf(col_id);
    return position ? std::string_view{view->column_names[*position]}
                    : std::string_view{};
  }
  const auto* column = FindColumn(*relation.table, col_id);
  return column ? std::string_view{column->name} : std::string_view{};
}

duckdb::LogicalType ScanBindData::ColumnTypeById(ColumnId col_id) const {
  if (view) {
    const auto position = ViewColumnOf(col_id);
    return position ? columns.types[*position] : duckdb::LogicalType::INVALID;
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
  return column && IsNotNull(relation.table->constraints, column->oid);
}

void ScanBindData::SetFilter(irs::Filter::ptr filter) {
  search.filter = std::move(filter);
  pinned_key = [&] {
    if (!MayPinKey()) {
      return PinnedKey::None;
    }
    if (PinsKeyValue(*this, KeyKinds::Unique)) {
      return PinnedKey::Unique;
    }
    return PinsKeyValue(*this, KeyKinds::All) ? PinnedKey::NonUnique
                                              : PinnedKey::None;
  }();
}

std::unique_ptr<duckdb::NodeStatistics> ScanBindData::Cardinality(
  duckdb::ClientContext& context) const {
  if (ts_dict.Active()) {
    return TsDictEstimation(context, *this);
  }
  const bool point_read = IsPointRead();
  if (point_read && pinned_key == PinnedKey::Unique) {
    return std::make_unique<duckdb::NodeStatistics>(1, 1);
  }
  const auto live = Read(context).version->LiveDocs();
  const auto* filter = search.filter.get();
  const auto estimate =
    filter ? EstimateFilterMatchCount(*filter, live,
                                      KeyTermsOf(*this, KeyKinds::Unique))
           : live;
  if (point_read) {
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
  return UniqueMatches(filter, KeyTermsOf(scan, KeyKinds::Unique));
}

std::optional<uint64_t> UniqueColumnBound(const ScanBindData& scan,
                                          ColumnId column,
                                          const duckdb::Expression& filter) {
  if (!scan.relation.OnTable() ||
      !IsSingleColumnKey(scan, column, KeyKinds::Unique)) {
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
    return optimizer::ResolveSearchColumnById(scan, context, it->second.column,
                                              it->second.column_stored);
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

float VectorScorerOptions::EffectiveRadius() const {
  constexpr auto kLargest = std::numeric_limits<float>::max();
  if (radius == kLargest) {
    return radius;
  }
  const auto outside = [&](uint32_t score) {
    const auto distance =
      ApplyScoreEmit(score_emit, duckdb::Radix::DecodeFloat(score));
    return !(radius_inclusive ? distance <= radius : distance < radius);
  };
  const auto best = score_emit == ScoreEmit::SqrtNeg ? 0.0F : kLargest;
  const auto first = duckdb::Radix::EncodeFloat(-kLargest);
  const auto farthest =
    irs::PartitionIndex(first, duckdb::Radix::EncodeFloat(best) + 1, outside);
  if (farthest == first) {
    return irs::RadiusThreshold(metric, -INFINITY);
  }
  const auto score = duckdb::Radix::DecodeFloat(farthest);
  return irs::RadiusThreshold(
    metric, radius_inclusive ? score : std::nextafter(score, -INFINITY));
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
    o->maxsim = vs.maxsim;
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
  o->maxsim = vs.maxsim;
  if (vs.maxsim) {
    o->maxsim_depth = static_cast<uint32_t>(
      std::min<uint64_t>(uint64_t{vs.top_k} * vs.maxsim_overfetch,
                         std::numeric_limits<uint32_t>::max()));
  }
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
    const auto& scan =
      irs::utils::downCast<duckdb::PhysicalTableScan>(source.get());
    if (scan.function.function != &IResearchScanFunction) {
      continue;
    }
    irs::utils::downCast<ScanBindData>(*scan.bind_data).share_payloads = true;
  }
}

}  // namespace sdb::connector
