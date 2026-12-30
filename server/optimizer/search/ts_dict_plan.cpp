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

#include "server/optimizer/search/ts_dict_plan.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <functional>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_type.hpp"
#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/search/filters/all.hpp"
#include "iresearch/search/filters/automaton.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/levenshtein.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/search/filters/range.hpp"
#include "iresearch/search/filters/rules/boolean.hpp"
#include "iresearch/search/filters/rules/optimizer.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/tokenizer/pool.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/function/binder.hpp"
#include "server/function/search/search.hpp"
#include "server/function/search/ts_query_codec.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/search/filter_builder.hpp"
#include "server/optimizer/search/plan.hpp"
#include "server/optimizer/search/plan_common.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/unnest.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/index/expression.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/deep_copy.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/unnest.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/storage/index_form.hpp"
#include "server/storage/index_terms.hpp"

namespace sdb::optimizer {
namespace {

using connector::TsDictColumn;
using TsDictReq = connector::TsDictRequest;

struct TsDictColumnSpec {
  connector::ColumnId virtual_id;
  duckdb::LogicalTypeId type;
  std::string_view prefix;
};

constexpr TsDictColumnSpec SpecOf(TsDictColumn kind) {
  switch (kind) {
    case TsDictColumn::Term:
      return {connector::kInvertedIndexTermId, duckdb::LogicalTypeId::VARCHAR,
              connector::kTermName};
    case TsDictColumn::TermRaw:
      return {connector::kInvertedIndexTermRawId, duckdb::LogicalTypeId::BLOB,
              connector::kTermRawName};
    case TsDictColumn::Count:
      return {connector::kInvertedIndexTermCountId,
              duckdb::LogicalTypeId::INTEGER, connector::kTermCountName};
    case TsDictColumn::Freq:
      return {connector::kInvertedIndexTermFreqId,
              duckdb::LogicalTypeId::BIGINT, connector::kTermFreqName};
    case TsDictColumn::Score:
      return {connector::kInvertedIndexTermScoreId,
              duckdb::LogicalTypeId::FLOAT, connector::kTermScoreName};
  }
  return {};
}

std::optional<TsDictColumn> KindOf(connector::ColumnId id) {
  switch (id) {
    case connector::kInvertedIndexTermId:
      return TsDictColumn::Term;
    case connector::kInvertedIndexTermRawId:
      return TsDictColumn::TermRaw;
    case connector::kInvertedIndexTermCountId:
      return TsDictColumn::Count;
    case connector::kInvertedIndexTermFreqId:
      return TsDictColumn::Freq;
    case connector::kInvertedIndexTermScoreId:
      return TsDictColumn::Score;
    default:
      return std::nullopt;
  }
}

bool IsTermColumn(connector::ColumnId id) {
  return id == connector::kInvertedIndexTermId ||
         id == connector::kInvertedIndexTermRawId;
}

std::string TsDictColName(const connector::ScanBindData& bind_data,
                          irs::field_id field_id, TsDictColumn kind) {
  return absl::StrCat(SpecOf(kind).prefix,
                      bind_data.DisplayColumnName(field_id));
}

constexpr std::optional<std::pair<TsDictColumn, std::string_view>> TsDictFnFor(
  std::string_view fn) {
  using Fn = std::pair<TsDictColumn, std::string_view>;
  if (fn == connector::kTsDictAgg) {
    return Fn{TsDictColumn::Term, "list"};
  }
  if (fn == connector::kTsDictRawAgg) {
    return Fn{TsDictColumn::TermRaw, "list"};
  }
  if (fn == connector::kTsDictCount) {
    return Fn{TsDictColumn::Count, "list"};
  }
  if (fn == connector::kTsDictFreq) {
    return Fn{TsDictColumn::Freq, "list"};
  }
  if (fn == connector::kTsDictScore) {
    return Fn{TsDictColumn::Score, "list"};
  }
  if (fn == connector::kTsDictMin) {
    return Fn{TsDictColumn::Term, "min"};
  }
  if (fn == connector::kTsDictMax) {
    return Fn{TsDictColumn::Term, "max"};
  }
  return std::nullopt;
}

duckdb::idx_t EnsureTsDictColumn(PlannedScan& scan, TsDictReq& req,
                                 TsDictColumn kind) {
  auto& bind_column = req.bind_columns[kind];
  if (bind_column != duckdb::DConstants::INVALID_INDEX) {
    const auto get_column = scan.GetColumnOf(bind_column);
    SDB_ASSERT(get_column != duckdb::DConstants::INVALID_INDEX);
    return get_column;
  }
  const auto spec = SpecOf(kind);
  const auto appended =
    scan.Append(spec.virtual_id, duckdb::LogicalType{spec.type},
                TsDictColName(scan.Bind(), req.display_id, kind));
  bind_column = appended.bind_column;
  return appended.get_column;
}

struct TsDictColumnRef {
  size_t request;
  TsDictColumn kind;
};

class TsDictColumnMap {
 public:
  explicit TsDictColumnMap(const connector::TsDictSpec& spec) {
    for (size_t r = 0; r != spec.requests.size(); ++r) {
      for (const auto kind : magic_enum::enum_values<TsDictColumn>()) {
        if (const auto column = spec.requests[r].bind_columns[kind];
            column != duckdb::DConstants::INVALID_INDEX) {
          _columns.try_emplace(column, TsDictColumnRef{r, kind});
        }
      }
    }
  }

  std::optional<TsDictColumnRef> Find(const PlannedScan& scan,
                                      duckdb::ColumnBinding binding) const {
    const auto it = _columns.find(PrimaryColumn(binding, scan.Get()));
    if (it == _columns.end()) {
      return std::nullopt;
    }
    return it->second;
  }

 private:
  irs::containers::FlatHashMap<duckdb::idx_t, TsDictColumnRef> _columns;
};

std::unique_ptr<duckdb::Expression> BuildTsDictAggregate(
  duckdb::ClientContext& context, std::string_view agg_name,
  std::unique_ptr<duckdb::Expression> child) {
  const auto& function =
    *catalog::Builtins::Get().Find(catalog::Kind::Aggregate, agg_name);
  std::vector<
    std::pair<duckdb::Identifier, std::unique_ptr<duckdb::Expression>>>
    args;
  args.emplace_back(duckdb::Identifier{}, std::move(child));
  duckdb::ErrorData error;
  auto result = duckdb::FunctionBinder{context}.BindAggregateFunction(
    function, std::move(args), error);
  if (!result) {
    error.Throw();
  }
  return result;
}

// With several fields the scan emits each field's terms in its own rows and
// leaves other fields' columns NULL; the list aggregate must skip those.
// count/min/max already ignore NULLs.
void SkipOtherFields(duckdb::BoundAggregateExpression& aggregate) {
  if (aggregate.Function().GetName() != "list") {
    return;
  }
  auto is_not_null = std::make_unique<duckdb::BoundOperatorExpression>(
    duckdb::ExpressionType::OPERATOR_IS_NOT_NULL, duckdb::LogicalType::BOOLEAN);
  is_not_null->GetChildrenMutable().push_back(
    aggregate.GetChildren()[0]->Copy());
  aggregate.GetFilterMutable() = std::move(is_not_null);
}

std::unique_ptr<duckdb::Expression> MakeTsDictAggregate(
  PlanIndex& index, duckdb::ClientContext& context, PlannedScan& scan,
  irs::field_id field_id, irs::DictLayout layout, bool bytes,
  irs::field_id display_id, TsDictColumn kind, std::string_view agg_name,
  duckdb::ColumnBinding anchor, const duckdb::Identifier& alias) {
  auto& req = scan.Bind().ts_dict.For(field_id);
  req.display_id = display_id;
  req.layout = layout;
  req.bytes = bytes;
  const duckdb::LogicalType col_type{SpecOf(kind).type};
  const auto get_column = EnsureTsDictColumn(scan, req, kind);
  using enum connector::TsDictTermUses;
  req.term_uses |= agg_name == "min" ? Min : agg_name == "max" ? Max : Full;
  const auto name = TsDictColName(scan.Bind(), display_id, kind);
  const auto binding =
    index.Expose(context, anchor, scan, get_column, name, col_type);
  auto result =
    BuildTsDictAggregate(context, agg_name,
                         std::make_unique<duckdb::BoundColumnRefExpression>(
                           duckdb::Identifier{name}, col_type, binding));
  result->SetAlias(alias);
  return result;
}

const duckdb::BoundColumnRefExpression* SingleColumnRefChild(
  const duckdb::BoundAggregateExpression& agg) {
  const auto& children = agg.GetChildren();
  if (children.size() != 1 || children[0]->GetExpressionClass() !=
                                duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    return nullptr;
  }
  return &irs::utils::downCast<duckdb::BoundColumnRefExpression>(*children[0]);
}

const duckdb::LogicalGet* TsDictSourceGet(const duckdb::LogicalOperator& aggr) {
  const auto* node = &aggr;
  while (node->children.size() == 1) {
    node = node->children[0].get();
    switch (node->type) {
      case duckdb::LogicalOperatorType::LOGICAL_GET:
        return &irs::utils::downCast<duckdb::LogicalGet>(*node);
      case duckdb::LogicalOperatorType::LOGICAL_PROJECTION:
      case duckdb::LogicalOperatorType::LOGICAL_FILTER:
        break;
      default:
        return nullptr;
    }
  }
  return nullptr;
}

std::unique_ptr<duckdb::Expression> PushdownTsDictCall(
  duckdb::BoundAggregateExpression& agg, PlanIndex& plan,
  const duckdb::LogicalGet* source, duckdb::ClientContext& context) {
  const auto& fn = agg.Function().GetName().GetIdentifierName();
  const auto fn_info = TsDictFnFor(fn);
  SDB_ASSERT(fn_info.has_value());
  const auto* col_ref = SingleColumnRefChild(agg);
  if (!col_ref) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(fn, "() argument must be an indexed column"));
  }
  const auto resolved = plan.Column(col_ref->Binding());
  if (!resolved || &resolved.scan->Get() != source) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(fn, "() requires an inverted index scan in the same sub-query"));
  }
  auto& scan = *resolved.scan;
  const auto col_id = scan.IdOf(resolved.binding);
  if (col_id == connector::kInvalidColumnId) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(fn, "(): column not found in index"));
  }
  const auto& index = scan.Bind().relation.config;
  const auto* info = index->FindColumnInfo(col_id);
  const auto& col_type = col_ref->GetReturnType();
  const auto element = irs::analysis::ElementType(col_type).id();
  if (!info || !info->IsTermDict() ||
      (element != duckdb::LogicalTypeId::VARCHAR &&
       element != duckdb::LogicalTypeId::BLOB)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(fn, "(): column has no text term dictionary"),
      ERR_HINT("ts_dict_agg requires a text-tokenized or keyword VARCHAR "
               "column, or an array of such"));
  }

  const auto [kind, agg_name] = *fn_info;
  const bool bytes = element == duckdb::LogicalTypeId::BLOB;
  if (kind == TsDictColumn::Term) {
    const auto output =
      index->ResolveTermType(index->TermField(col_id), element);
    if (output != duckdb::LogicalTypeId::VARCHAR) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(fn, "(): column has no text term dictionary"),
                      ERR_HINT("its terms are ", magic_enum::enum_name(output),
                               ", which ts_dict_raw_agg returns"));
    }
  }
  const auto field = index->TermField(col_id);
  scan.Bind().ts_dict.For(field).lifts_fuzzy_cap = true;
  return MakeTsDictAggregate(
    plan, context, scan, field,
    connector::term_dict::LayoutOf(col_type, info->HasJsonLeafFields()), bytes,
    col_id, kind, agg_name, col_ref->Binding(), agg.GetAlias());
}

void CollectTsDictScans(duckdb::LogicalOperator& op,
                        std::vector<const connector::ScanBindData*>& out) {
  if (op.type == duckdb::LogicalOperatorType::LOGICAL_GET) {
    if (const auto* bind = SearchBindOf(op); bind && bind->ts_dict.Active()) {
      out.push_back(bind);
    }
    return;
  }
  for (auto& child : op.children) {
    CollectTsDictScans(*child, out);
  }
}

bool IsTermGroup(TsDictColumn kind) {
  return kind == TsDictColumn::Term || kind == TsDictColumn::TermRaw;
}

struct TsDictGroupEntry {
  duckdb::ColumnBinding source;
  duckdb::LogicalType source_type;
  TsDictColumn kind;
  size_t req_index;
  duckdb::ColumnBinding output;
  duckdb::LogicalType output_type;
};

std::unique_ptr<duckdb::LogicalOperator> InjectTsDictGroupBy(
  std::unique_ptr<duckdb::LogicalOperator> child,
  std::span<std::unique_ptr<duckdb::Expression>> consumer_roots,
  PlannedScan& scan, PlanIndex& index, duckdb::Binder& binder,
  duckdb::ClientContext& context) {
  const auto get_ti = scan.Get().table_index;
  auto& ss = scan.Bind();
  const TsDictColumnMap owners{ss.ts_dict};

  std::vector<TsDictGroupEntry> entries;
  irs::containers::FlatHashMap<connector::BindingKey, size_t> entry_of;
  const auto find_entry =
    [&](const duckdb::ColumnBinding& b) -> TsDictGroupEntry* {
    const auto it = entry_of.find(connector::MakeBindingKey(b));
    return it == entry_of.end() ? nullptr : &entries[it->second];
  };
  const auto add_entry = [&](TsDictGroupEntry entry) {
    entry_of.try_emplace(connector::MakeBindingKey(entry.source),
                         entries.size());
    entries.push_back(std::move(entry));
  };

  for (auto& root : consumer_roots) {
    duckdb::ExpressionIterator::VisitExpressionClassMutable(
      root, duckdb::ExpressionClass::BOUND_COLUMN_REF,
      [&](std::unique_ptr<duckdb::Expression>& ref_expr) {
        auto& ref =
          irs::utils::downCast<duckdb::BoundColumnRefExpression>(*ref_expr);
        if (find_entry(ref.Binding())) {
          return;
        }
        const auto resolved = index.Walk(ref.Binding()).binding;
        if (resolved.table_index != get_ti) {
          return;
        }
        const auto col = owners.Find(scan, resolved);
        if (!col) {
          return;
        }
        add_entry({
          .source = ref.Binding(),
          .source_type = ref.GetReturnType(),
          .kind = col->kind,
          .req_index = col->request,
        });
      });
  }
  SDB_ASSERT(!entries.empty());

  std::vector<std::optional<duckdb::ColumnBinding>> anchors(
    ss.ts_dict.requests.size());
  std::vector<bool> grouped(ss.ts_dict.requests.size(), false);
  for (const auto& e : entries) {
    anchors[e.req_index] = e.source;
    grouped[e.req_index] = grouped[e.req_index] || IsTermGroup(e.kind);
  }
  for (size_t r = 0; r < ss.ts_dict.requests.size(); ++r) {
    if (!anchors[r] || grouped[r]) {
      continue;
    }
    auto& req = ss.ts_dict.requests[r];
    const auto get_column =
      EnsureTsDictColumn(scan, req, TsDictColumn::TermRaw);
    req.term_uses |= connector::TsDictTermUses::Full;
    const auto source =
      index.Expose(context, *anchors[r], scan, get_column,
                   TsDictColName(ss, req.display_id, TsDictColumn::TermRaw),
                   duckdb::LogicalType::BLOB);
    add_entry({
      .source = source,
      .source_type = duckdb::LogicalType::BLOB,
      .kind = TsDictColumn::TermRaw,
      .req_index = r,
    });
  }

  const auto group_index = binder.GenerateTableIndex();
  const auto agg_index = binder.GenerateTableIndex();
  const auto groupings_index = binder.GenerateTableIndex();

  std::vector<std::unique_ptr<duckdb::Expression>> groups;
  for (auto& e : entries) {
    if (!IsTermGroup(e.kind)) {
      continue;
    }
    e.output = {group_index, duckdb::ProjectionIndex{groups.size()}};
    e.output_type = e.source_type;
    groups.push_back(std::make_unique<duckdb::BoundColumnRefExpression>(
      e.source_type, e.source));
  }
  std::vector<std::unique_ptr<duckdb::Expression>> select_list;
  for (auto& e : entries) {
    if (IsTermGroup(e.kind)) {
      continue;
    }
    auto agg = BuildTsDictAggregate(
      context, e.kind == TsDictColumn::Score ? "max" : "sum",
      std::make_unique<duckdb::BoundColumnRefExpression>(e.source_type,
                                                         e.source));
    e.output = {agg_index, duckdb::ProjectionIndex{select_list.size()}};
    e.output_type = agg->GetReturnType();
    select_list.push_back(std::move(agg));
  }

  auto aggregate = std::make_unique<duckdb::LogicalAggregate>(
    group_index, agg_index, std::move(select_list));
  aggregate->groupings_index = groupings_index;
  aggregate->groups = std::move(groups);
  aggregate->children.push_back(std::move(child));
  aggregate->ResolveOperatorTypes();
  aggregate->group_stats.resize(aggregate->groups.size());

  for (auto& root : consumer_roots) {
    duckdb::ExpressionIterator::VisitExpressionClassMutable(
      root, duckdb::ExpressionClass::BOUND_COLUMN_REF,
      [&](std::unique_ptr<duckdb::Expression>& ref_expr) {
        auto& ref =
          irs::utils::downCast<duckdb::BoundColumnRefExpression>(*ref_expr);
        auto* e = find_entry(ref.Binding());
        if (!e) {
          return;
        }
        std::unique_ptr<duckdb::Expression> repl =
          std::make_unique<duckdb::BoundColumnRefExpression>(
            ref.GetAlias(), e->output_type, e->output);
        if (e->output_type != e->source_type) {
          repl = duckdb::BoundCastExpression::AddCastToType(
            context, std::move(repl), e->source_type);
        }
        ref_expr = std::move(repl);
      });
  }

  return aggregate;
}

bool AnyExpressionOutside(
  const duckdb::LogicalOperator& op, const duckdb::LogicalOperator& skip,
  absl::FunctionRef<bool(const duckdb::Expression&)> matches) {
  if (&op == &skip) {
    return false;
  }
  bool found = false;
  duckdb::LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<duckdb::Expression>* expr) {
      found = found || matches(**expr);
    });
  return found || absl::c_any_of(op.children, [&](const auto& child) {
           return AnyExpressionOutside(*child, skip, matches);
         });
}

bool ReadsTable(const duckdb::LogicalOperator& op,
                const duckdb::LogicalOperator& skip, duckdb::TableIndex table) {
  return AnyExpressionOutside(op, skip, [&](const duckdb::Expression& expr) {
    return duckdb::ExpressionIterator::AnyExpression<
      duckdb::BoundColumnRefExpression>(
      expr, [&](const duckdb::BoundColumnRefExpression& ref) {
        return ref.Binding().table_index == table;
      });
  });
}

}  // namespace

// `unnest(ts_dict_agg(f))` builds a per-group LIST then explodes it back to one
// row per term -- an identity round-trip over the rows the term-dict scan
// already emits. Collapse `Unnest( Aggregate[list(col)...] )` into a plain
// projection of those columns when the subtree is a term-dict scan.
void CollapseTsDictUnnest(std::unique_ptr<duckdb::LogicalOperator>& plan,
                          duckdb::optional_ptr<duckdb::LogicalOperator> parent,
                          const duckdb::LogicalOperator& root,
                          PlanIndex& index) {
  auto& unnest = irs::utils::downCast<duckdb::LogicalUnnest>(*plan);
  if (plan->children.size() != 1 ||
      plan->children[0]->type !=
        duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return;
  }
  auto& agg =
    irs::utils::downCast<duckdb::LogicalAggregate>(*plan->children[0]);
  if (!agg.groups.empty() || agg.children.size() != 1 ||
      ReadsTable(root, *plan, agg.aggregate_index)) {
    return;
  }
  for (auto& a : agg.expressions) {
    if (a->GetExpressionClass() != duckdb::ExpressionClass::BOUND_AGGREGATE) {
      return;
    }
    auto& ba = irs::utils::downCast<duckdb::BoundAggregateExpression>(*a);
    if (ba.Function().GetPrimaryName() != "list" ||
        ba.GetChildren().size() != 1 || ba.IsDistinct() || ba.GetFilter() ||
        ba.GetOrderBys()) {
      return;
    }
    const auto* inner = ba.GetChildren()[0].get();
    if (duckdb::BoundCastExpression::IsCast(*inner)) {
      inner = &duckdb::BoundCastExpression::Child(
        irs::utils::downCast<duckdb::BoundFunctionExpression>(*inner));
    }
    if (inner->GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_COLUMN_REF) {
      return;
    }
  }
  // Only safe for a single enumerated field of a single dict scan: with
  // several fields (or several scans) the terms live in disjoint rows, so
  // unnest must positionally zip the lists (DuckDB's normal Unnest) rather
  // than read the scan rows directly.
  std::vector<const connector::ScanBindData*> scans;
  CollectTsDictScans(*agg.children[0], scans);
  if (scans.size() != 1 || scans.front()->ts_dict.requests.size() != 1) {
    return;
  }

  std::vector<duckdb::idx_t> list_indexes;
  list_indexes.reserve(unnest.expressions.size());
  for (auto& u : unnest.expressions) {
    if (u->GetExpressionClass() != duckdb::ExpressionClass::BOUND_UNNEST) {
      return;
    }
    auto& bu = irs::utils::downCast<duckdb::BoundUnnestExpression>(*u);
    if (bu.Child()->GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_COLUMN_REF) {
      return;
    }
    const auto& ref =
      irs::utils::downCast<duckdb::BoundColumnRefExpression>(*bu.Child());
    if (ref.Binding().table_index != agg.aggregate_index) {
      return;
    }
    const auto k = ref.Binding().column_index.GetIndex();
    if (k >= agg.expressions.size()) {
      return;
    }
    list_indexes.push_back(k);
  }

  std::vector<std::unique_ptr<duckdb::Expression>> proj_exprs;
  proj_exprs.reserve(list_indexes.size());
  for (duckdb::idx_t i = 0; i < list_indexes.size(); ++i) {
    const auto k = list_indexes[i];
    auto& input = irs::utils::downCast<duckdb::BoundAggregateExpression>(
                    *agg.expressions[k])
                    .GetChildrenMutable()[0];
    const auto rest = std::span{list_indexes}.subspan(i + 1);
    proj_exprs.push_back(absl::c_linear_search(rest, k) ? input->Copy()
                                                        : std::move(input));
  }

  auto child = std::move(agg.children[0]);
  if (duckdb::LogicalProjection::TryInline(parent, proj_exprs,
                                           unnest.unnest_index)) {
    plan = std::move(child);
    return;
  }
  auto proj = std::make_unique<duckdb::LogicalProjection>(
    unnest.unnest_index, std::move(proj_exprs));
  irs::containers::ReserveMore(proj->types, proj->expressions.size());
  for (auto& e : proj->expressions) {
    proj->types.push_back(e->GetReturnType());
  }
  proj->children.push_back(std::move(child));
  plan = std::move(proj);
  index.Add(*plan);
}

namespace {

void LimitByScore(duckdb::LogicalLimit& limit,
                  absl::FunctionRef<const PlanIndex&()> plan) {
  if (limit.children.size() != 1 ||
      limit.limit_val.Type() != duckdb::LimitNodeType::CONSTANT_VALUE) {
    return;
  }
  auto rows = limit.limit_val.GetConstantValue();
  switch (limit.offset_val.Type()) {
    case duckdb::LimitNodeType::UNSET:
      break;
    case duckdb::LimitNodeType::CONSTANT_VALUE:
      rows += limit.offset_val.GetConstantValue();
      break;
    default:
      return;
  }
  const auto skip_projections = [](duckdb::LogicalOperator* op) {
    while (op->type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION &&
           op->children.size() == 1) {
      op = op->children[0].get();
    }
    return op;
  };
  auto* order_op = skip_projections(limit.children[0].get());
  if (rows == 0 ||
      order_op->type != duckdb::LogicalOperatorType::LOGICAL_ORDER_BY ||
      order_op->children.size() != 1) {
    return;
  }
  auto& order = irs::utils::downCast<duckdb::LogicalOrder>(*order_op);
  if (order.orders.empty() ||
      order.orders.front().type != duckdb::OrderType::DESCENDING ||
      order.orders.front().expression->GetExpressionType() !=
        duckdb::ExpressionType::BOUND_COLUMN_REF) {
    return;
  }
  auto* merge_op = skip_projections(order.children[0].get());
  if (merge_op->type !=
        duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
      merge_op->children.size() != 1) {
    return;
  }
  auto& merge = irs::utils::downCast<duckdb::LogicalAggregate>(*merge_op);
  auto* source_op = skip_projections(merge.children[0].get());
  auto* bind = SearchBindOf(*source_op);
  if (!bind || !bind->ts_dict.Active() || bind->ts_dict.requests.size() != 1) {
    return;
  }
  const auto& get = irs::utils::downCast<duckdb::LogicalGet>(*source_op);
  auto& ss = *bind;
  auto& req = ss.ts_dict.requests.front();
  if (ss.search.filter || get.table_filters.HasFilters() ||
      !req.having_filter ||
      req.having_filter->type() !=
        irs::Type<irs::LevenshteinAutomatonFilter>::id()) {
    return;
  }
  const auto kind_of =
    [&](const duckdb::Expression& expr) -> std::optional<TsDictColumn> {
    if (expr.GetExpressionType() != duckdb::ExpressionType::BOUND_COLUMN_REF) {
      return std::nullopt;
    }
    const auto source = plan().Walk(
      irs::utils::downCast<duckdb::BoundColumnRefExpression>(expr).Binding());
    const auto bind_column = PrimaryColumn(source.binding, get);
    if (bind_column >= ss.columns.ids.size()) {
      return std::nullopt;
    }
    return KindOf(ss.columns.ids[bind_column]);
  };
  for (const auto& group : merge.groups) {
    const auto kind = kind_of(*group);
    if (!kind || !IsTermGroup(*kind)) {
      return;
    }
  }
  const auto key =
    plan()
      .Walk(irs::utils::downCast<duckdb::BoundColumnRefExpression>(
              *order.orders.front().expression)
              .Binding())
      .binding;
  if (key.table_index != merge.aggregate_index ||
      key.column_index.GetIndex() >= merge.expressions.size()) {
    return;
  }
  const auto& score = *merge.expressions[key.column_index.GetIndex()];
  if (score.GetExpressionClass() != duckdb::ExpressionClass::BOUND_AGGREGATE) {
    return;
  }
  const auto& max =
    irs::utils::downCast<duckdb::BoundAggregateExpression>(score);
  if (max.Function().GetName() != "max" || max.GetChildren().size() != 1 ||
      kind_of(*max.GetChildren()[0]) != TsDictColumn::Score) {
    return;
  }
  const auto term_group = [&](const duckdb::ColumnBinding& binding) {
    const auto resolved = plan().Walk(binding).binding;
    return resolved.table_index == merge.group_index &&
           resolved.column_index.GetIndex() < merge.groups.size() &&
           kind_of(*merge.groups[resolved.column_index.GetIndex()]) ==
             TsDictColumn::Term;
  };
  bool with_ties = true;
  if (order.orders.size() > 1) {
    const auto& next = order.orders[1];
    with_ties =
      next.type != duckdb::OrderType::ASCENDING ||
      next.expression->GetExpressionType() !=
        duckdb::ExpressionType::BOUND_COLUMN_REF ||
      !term_group(
        irs::utils::downCast<duckdb::BoundColumnRefExpression>(*next.expression)
          .Binding());
  } else {
    auto& input = *order.children[0];
    input.ResolveOperatorTypes();
    const auto bindings = input.GetColumnBindings();
    for (size_t i = 0; i != bindings.size() && with_ties; ++i) {
      if (!term_group(bindings[i])) {
        continue;
      }
      auto ref =
        input.type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION
          ? std::make_unique<duckdb::BoundColumnRefExpression>(
              input.expressions[i]->GetAlias(), input.types[i], bindings[i])
          : std::make_unique<duckdb::BoundColumnRefExpression>(input.types[i],
                                                               bindings[i]);
      order.orders.emplace_back(duckdb::OrderType::ASCENDING,
                                duckdb::OrderByNullType::NULLS_LAST,
                                std::move(ref));
      with_ties = false;
    }
  }
  auto capped = std::make_shared<irs::LevenshteinAutomatonFilter>(
    irs::utils::downCast<irs::LevenshteinAutomatonFilter>(*req.having_filter));
  capped->mutable_options()->max_terms = rows;
  capped->mutable_options()->with_ties = with_ties;
  req.having_filter = std::move(capped);
}

void LimitTsDictEnumerations(duckdb::LogicalOperator& op,
                             absl::FunctionRef<const PlanIndex&()> plan) {
  if (op.type == duckdb::LogicalOperatorType::LOGICAL_LIMIT) {
    LimitByScore(irs::utils::downCast<duckdb::LogicalLimit>(op), plan);
  }
  for (auto& child : op.children) {
    LimitTsDictEnumerations(*child, plan);
  }
}

}  // namespace

void LimitTsDictEnumerations(duckdb::LogicalOperator& plan) {
  std::optional<PlanIndex> index;
  LimitTsDictEnumerations(plan, [&]() -> const PlanIndex& {
    if (!index) {
      index.emplace(plan);
    }
    return *index;
  });
}

namespace {

struct KeywordDictAgg {
  duckdb::ColumnBinding binding;
  irs::field_id field_id;
  connector::ColumnId col_id;
  std::string_view agg;
};

// Classifies every column reference in a predicate against a set of
// enumerated fields: the matched key (or several -> multi_enum), the
// term virtual column, and everything else (non_enum).
struct EnumFieldRefs {
  std::optional<size_t> matched_key;
  bool multi_enum = false;
  bool term_virtual = false;
  bool non_enum = false;
  bool any_ref = false;

  bool OnlyField() const { return (matched_key || term_virtual) && !non_enum; }
};

bool DenotesTerm(const duckdb::LogicalType& type,
                 const search::FormField* info) {
  const auto layout =
    connector::term_dict::LayoutOf(type, info && info->HasJsonLeafFields());
  return !irs::IsList(layout) && !irs::IsJson(layout);
}

void CollectEnumFieldRefs(
  const duckdb::Expression& expr,
  const irs::containers::FlatHashMap<irs::field_id, size_t>& key_by_field,
  const PlannedScan& scan, EnumFieldRefs& refs) {
  duckdb::ExpressionIterator::VisitExpression<duckdb::BoundColumnRefExpression>(
    expr, [&](const duckdb::BoundColumnRefExpression& ref) {
      refs.any_ref = true;
      const auto col_id = scan.IdOf(ref.Binding());
      if (IsTermColumn(col_id)) {
        refs.term_virtual = true;
        return;
      }
      if (col_id != connector::kInvalidColumnId) {
        const auto& index = *scan.Bind().relation.config;
        const auto it = key_by_field.find(index.TermField(col_id));
        if (it != key_by_field.end() &&
            DenotesTerm(ref.GetReturnType(), index.FindColumnInfo(col_id))) {
          if (!refs.matched_key) {
            refs.matched_key = it->second;
          } else if (*refs.matched_key != it->second) {
            refs.multi_enum = true;
          }
          return;
        }
      }
      refs.non_enum = true;
    });
}

connector::ColumnId ColumnFilterTarget(const duckdb::Expression& expr,
                                       const PlannedScan& scan) {
  using C = duckdb::ExpressionClass;
  using T = duckdb::ExpressionType;
  auto col = connector::kInvalidColumnId;
  const auto walk = [&](this auto& self, const duckdb::Expression& e) -> bool {
    const auto cls = e.GetExpressionClass();
    if (cls == C::BOUND_COLUMN_REF) {
      const auto id = scan.IdOf(
        irs::utils::downCast<duckdb::BoundColumnRefExpression>(e).Binding());
      if (id == connector::kInvalidColumnId ||
          (col != connector::kInvalidColumnId && col != id)) {
        return false;
      }
      col = id;
      return true;
    }
    if (cls == C::BOUND_SUBQUERY) {
      return false;
    }
    const auto type = e.GetExpressionType();
    if (type == T::COMPARE_IN || type == T::COMPARE_NOT_IN ||
        type == T::CONJUNCTION_OR) {
      return false;
    }
    bool ok = true;
    duckdb::ExpressionIterator::EnumerateChildren(
      e, [&](const duckdb::Expression& child) { ok = ok && self(child); });
    return ok;
  };
  return walk(expr) ? col : connector::kInvalidColumnId;
}

const duckdb::BoundColumnRefExpression* OnlyColumn(
  const duckdb::Expression& expr) {
  const duckdb::BoundColumnRefExpression* column = nullptr;
  const auto walk = [&](this auto& self, const duckdb::Expression& e) -> bool {
    if (e.GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF) {
      const auto& ref =
        irs::utils::downCast<duckdb::BoundColumnRefExpression>(e);
      if (column && column->Binding() != ref.Binding()) {
        return false;
      }
      column = &ref;
      return true;
    }
    bool one = true;
    duckdb::ExpressionIterator::EnumerateChildren(
      e, [&](const duckdb::Expression& child) { one = one && self(child); });
    return one;
  };
  return walk(expr) ? column : nullptr;
}

bool IsIncludedColumn(connector::ColumnId col, const PlannedScan& scan) {
  const auto* info = scan.Bind().relation.config->FindColumnInfo(col);
  return info && info->IsStored();
}

bool IsReadableColumn(connector::ColumnId col, const PlannedScan& scan) {
  const auto& relation = scan.Bind().relation;
  return col > connector::kMaxRealColumnIdValue ? relation.StoresExpression(col)
                                                : relation.Stores(col);
}

bool ComputesOverColumn(const duckdb::Expression& expr) {
  using C = duckdb::ExpressionClass;
  using T = duckdb::ExpressionType;
  const auto cls = expr.GetExpressionClass();
  if (cls == C::BOUND_COLUMN_REF || cls == C::BOUND_CONSTANT) {
    return false;
  }
  const auto type = expr.GetExpressionType();
  const bool plain_comparison =
    type == T::COMPARE_EQUAL || type == T::COMPARE_NOTEQUAL ||
    type == T::COMPARE_LESSTHAN || type == T::COMPARE_GREATERTHAN ||
    type == T::COMPARE_LESSTHANOREQUALTO ||
    type == T::COMPARE_GREATERTHANOREQUALTO || type == T::CONJUNCTION_AND;
  if (!plain_comparison) {
    return !expr.IsFoldable();
  }
  bool found = false;
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) {
      found = found || ComputesOverColumn(child);
    });
  return found;
}

struct TsDictFacetKey {
  std::unique_ptr<duckdb::Expression> source;
  irs::field_id field_id = irs::field_limits::invalid();
  connector::ColumnId col_id = connector::kInvalidColumnId;
  bool nullable = false;
};

// GROUP BY facet -> term-dictionary scan conversion. Convert() rewrites
// the aggregate in place when every phase accepts and leaves the plan
// untouched otherwise. Phases, in order: grouping shape, group keys
// (indexed keyword columns/expressions of ONE scan over the target),
// aggregates (count_star, or count(<front key column>) on a NOT NULL
// key), WHERE claimability dry-run, then emission: scan term/count
// columns, grouping-set collapse, aggregate rewrite, projection rebuild.
class TsDictFacetPushdown {
 public:
  TsDictFacetPushdown(std::unique_ptr<duckdb::LogicalOperator>& plan,
                      duckdb::optional_ptr<duckdb::LogicalOperator> parent,
                      duckdb::LogicalOperator& root, PlanIndex& index,
                      duckdb::LogicalGet& target,
                      duckdb::LogicalFilter* where_filter,
                      duckdb::Binder& binder, duckdb::ClientContext& context)
    : _plan{plan},
      _parent{parent},
      _root{root},
      _plan_index{index},
      _target{target},
      _where{where_filter},
      _binder{binder},
      _context{context},
      _aggr{irs::utils::downCast<duckdb::LogicalAggregate>(*plan)},
      _multi_set{_aggr.grouping_sets.size() > 1},
      _found{index.Scan(target.table_index)} {}

  bool Convert();

 private:
  struct FacetCols {
    std::string term_name;
    std::string count_name;
    duckdb::ColumnBinding count_binding;
  };

  bool ShapeOk() const;
  const search::IndexConfig& Index() const {
    return *_found->Bind().relation.config;
  }
  bool BindToTarget(std::unique_ptr<duckdb::Expression>& expr) const;
  bool ResolveKey(TsDictFacetKey& key) const;
  bool ResolveKeys();
  bool AggregatesOk() const;
  bool WhereOk();
  bool OverProjection(const duckdb::Expression& conjunct) const;
  bool ReadsTermsFaster() const;
  bool AnswersConditionsAbove() const;
  void EmitScanColumns();
  void CollapseGroupingSets();
  void RewriteAggregates();
  void RebuildProjection();
  std::unique_ptr<duckdb::Expression> MakeCountRef(size_t g) const {
    return std::make_unique<duckdb::BoundColumnRefExpression>(
      duckdb::Identifier{_cols[g].count_name}, duckdb::LogicalType::INTEGER,
      _cols[g].count_binding);
  }
  bool NotNull() const { return !_keys.front().nullable; }

  std::unique_ptr<duckdb::LogicalOperator>& _plan;
  duckdb::optional_ptr<duckdb::LogicalOperator> _parent;
  duckdb::LogicalOperator& _root;
  PlanIndex& _plan_index;
  duckdb::LogicalGet& _target;
  duckdb::LogicalFilter* _where;
  duckdb::Binder& _binder;
  duckdb::ClientContext& _context;
  duckdb::LogicalAggregate& _aggr;
  const bool _multi_set;
  bool _filters_documents = false;

  PlannedScan* _found;
  std::vector<TsDictFacetKey> _keys;
  std::vector<FacetCols> _cols;
  std::vector<duckdb::LogicalType> _old_types;
};

// True if the expression tree contains a TSQUERY-typed node, i.e. an
// optimizer-claimed @@ ts_* matcher with no scalar fallback: such a predicate
// can only run as a claimed search filter, never as a post-filter.
bool ContainsTSQueryExpr(const duckdb::Expression& expr) {
  if (irs::pg::IsTsquery(expr.GetReturnType())) {
    return true;
  }
  bool found = false;
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) {
      found = found || ContainsTSQueryExpr(child);
    });
  return found;
}

template<typename Known>
bool BindToScan(std::unique_ptr<duckdb::Expression>& expr,
                const PlanIndex& index, duckdb::TableIndex scan,
                const Known& known) {
  if (expr->GetExpressionClass() != duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    bool bound = true;
    duckdb::ExpressionIterator::EnumerateChildren(
      *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
        bound = bound && BindToScan(child, index, scan, known);
      });
    return bound;
  }
  auto& ref = irs::utils::downCast<duckdb::BoundColumnRefExpression>(*expr);
  const auto [binding, computed, cte_ref] = index.Walk(ref.Binding());
  if (computed) {
    expr = computed->Copy();
    return BindToScan(expr, index, scan, known);
  }
  if (auto source = known(binding)) {
    expr = std::move(source);
    return true;
  }
  ref.BindingMutable() = binding;
  return binding.table_index == scan;
}

bool BindToScan(std::unique_ptr<duckdb::Expression>& expr,
                const PlanIndex& index, duckdb::TableIndex scan) {
  return BindToScan(expr, index, scan, [](duckdb::ColumnBinding) {
    return std::unique_ptr<duckdb::Expression>{};
  });
}

std::unique_ptr<duckdb::Expression> NotNullOf(
  std::unique_ptr<duckdb::Expression> filter) {
  std::unique_ptr<duckdb::Expression> column;
  duckdb::ExpressionIterator::VisitExpressionMutable<
    duckdb::BoundColumnRefExpression>(
    filter, [&](duckdb::BoundColumnRefExpression&,
                std::unique_ptr<duckdb::Expression>& ref) {
      if (!column) {
        column = std::move(ref);
      }
    });
  SDB_ASSERT(column);
  auto not_null = std::make_unique<duckdb::BoundOperatorExpression>(
    duckdb::ExpressionType::OPERATOR_IS_NOT_NULL, duckdb::LogicalType::BOOLEAN);
  not_null->GetChildrenMutable().push_back(std::move(column));
  return not_null;
}

// The implicit rewrites below are only sound for a bare `SELECT <aggs> FROM
// idx` shape, optionally with ONE filter whose every conjunct references only
// the enumerated field (the ts_dict claim then turns it into a term acceptor
// or a term post-filter). Anything else between the aggregate and the scan
// consumes document rows, which the term-dict scan no longer produces.
bool IsConstantTrue(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONSTANT) {
    return false;
  }
  const auto& value =
    irs::utils::downCast<duckdb::BoundConstantExpression>(expr).GetValue();
  return value.type().id() == duckdb::LogicalTypeId::BOOLEAN &&
         !value.IsNull() && duckdb::BooleanValue::Get(value);
}

bool IsAlwaysTrueFilter(const duckdb::LogicalFilter& filter) {
  if (filter.expressions.empty()) {
    return false;
  }
  for (const auto& expr : filter.expressions) {
    if (!IsConstantTrue(*expr)) {
      return false;
    }
  }
  return true;
}

std::pair<duckdb::LogicalGet*, duckdb::LogicalFilter*> ImplicitTsDictTarget(
  duckdb::LogicalOperator& aggr, duckdb::ClientContext& context) {
  auto* node = &aggr;
  duckdb::LogicalFilter* filter = nullptr;
  while (node->children.size() == 1) {
    auto* child = node->children[0].get();
    if (child->type == duckdb::LogicalOperatorType::LOGICAL_GET) {
      return {&irs::utils::downCast<duckdb::LogicalGet>(*child), filter};
    }
    if (child->type == duckdb::LogicalOperatorType::LOGICAL_FILTER) {
      auto& child_filter = irs::utils::downCast<duckdb::LogicalFilter>(*child);
      if (!IsAlwaysTrueFilter(child_filter)) {
        if (filter || duckdb::Optimizer::OptimizerDisabled(
                        context, duckdb::OptimizerType::FILTER_PUSHDOWN)) {
          return {nullptr, nullptr};
        }
        filter = &child_filter;
      }
    } else if (child->type != duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
      return {nullptr, nullptr};
    }
    node = child;
  }
  return {nullptr, nullptr};
}

// `array_agg(DISTINCT col)`, `count(DISTINCT col)`, `min(col)` and `max(col)`
// over a keyword-analyzed inverted-index column reduce exactly the field's
// distinct terms, so they can be served from the term dictionary. count/min/max
// skip NULLs and work on any such column, view-backed indexes included;
// list()/array_agg keeps a NULL element the term dictionary has none for, so it
// converts only for a proven-NOT-NULL table column and otherwise stays a scan.
std::optional<KeywordDictAgg> ClassifyKeywordDictAgg(
  duckdb::BoundAggregateExpression& agg, const PlanIndex& plan,
  const PlannedScan& target) {
  const auto name = agg.Function().GetPrimaryName();
  std::string_view agg_name;
  if (name == "list") {
    agg_name = "list";
  } else if (name == "count") {
    agg_name = "count";
  } else if (name == "min") {
    agg_name = "min";
  } else if (name == "max") {
    agg_name = "max";
  } else {
    return std::nullopt;
  }
  const bool is_list = agg_name == "list";
  if ((is_list || agg_name == "count") && !agg.IsDistinct()) {
    return std::nullopt;
  }
  if (agg.GetFilter() || agg.GetOrderBys()) {
    return std::nullopt;
  }
  const auto* col_ref_ptr = SingleColumnRefChild(agg);
  if (!col_ref_ptr) {
    return std::nullopt;
  }
  const auto& col_ref = *col_ref_ptr;
  if (col_ref.GetReturnType() != duckdb::LogicalType::VARCHAR) {
    return std::nullopt;
  }
  const auto resolved = plan.Walk(col_ref.Binding()).binding;
  if (resolved.table_index != target.Get().table_index) {
    return std::nullopt;
  }
  const auto col_id = target.IdOf(resolved);
  if (col_id == connector::kInvalidColumnId) {
    return std::nullopt;
  }
  const auto& index = target.Bind().relation.config;
  const auto field_id = index->TermField(col_id);
  if (!index->IsKeywordField(field_id)) {
    return std::nullopt;
  }
  if (is_list && !target.Bind().IsColumnNotNull(col_id)) {
    return std::nullopt;
  }
  return KeywordDictAgg{col_ref.Binding(), field_id, col_id, agg_name};
}

std::unique_ptr<duckdb::Expression> BuildKeywordTsDictAggregate(
  const KeywordDictAgg& match, PlanIndex& plan, duckdb::ClientContext& context,
  const duckdb::Identifier& alias, PlannedScan& target) {
  return MakeTsDictAggregate(
    plan, context, target, match.field_id, irs::DictLayout::String, false,
    match.col_id, TsDictColumn::Term, match.agg, match.binding, alias);
}

// `SELECT col, count(*) FROM idx GROUP BY col` over a keyword NOT NULL column
// is a facet: the groups are exactly the field's live terms and each group's
// size is the term's live doc count. The group key is repointed at the term
// column, every count(*) / count(col) becomes sum(term_count) (the user's own
// GROUP BY merges the per-segment rows), and a projection above casts the sums
// back to count's BIGINT. A bare GROUP BY with no aggregates converts too.
bool TsDictFacetPushdown::ShapeOk() const {
  if (!_multi_set) {
    return _aggr.groups.size() == 1;
  }
  if (_aggr.groups.size() != _aggr.grouping_sets.size() ||
      !_aggr.grouping_functions.empty()) {
    return false;
  }
  duckdb::GroupingSet covered;
  for (const auto& set : _aggr.grouping_sets) {
    if (set.size() != 1) {
      return false;
    }
    covered.insert(*set.begin());
  }
  return covered.size() == _aggr.groups.size();
}

bool TsDictFacetPushdown::BindToTarget(
  std::unique_ptr<duckdb::Expression>& expr) const {
  return BindToScan(
    expr, _plan_index, _target.table_index,
    [&](duckdb::ColumnBinding binding) -> std::unique_ptr<duckdb::Expression> {
      return binding.table_index == _aggr.group_index
               ? _keys[binding.column_index.GetIndex()].source->Copy()
               : nullptr;
    });
}

// Expression keys have no NOT NULL proof, so they always carry the
// null-marker field for the synthesized NULL group.
bool TsDictFacetPushdown::ResolveKey(TsDictFacetKey& key) const {
  const auto& index = Index();
  const auto& source = *key.source;
  if (source.GetExpressionClass() ==
      duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    key.col_id = _found->IdOf(
      irs::utils::downCast<duckdb::BoundColumnRefExpression>(source).Binding());
    if (key.col_id == connector::kInvalidColumnId) {
      return false;
    }
    key.field_id = index.TermField(key.col_id);
    key.nullable = !_found->Bind().IsColumnNotNull(key.col_id);
    return !key.nullable || index.FindColumnInfo(key.col_id);
  }
  if (!index.HasTermExpressions() ||
      SingleReferencedTableIndex(source) != _found->Get().table_index ||
      !connector::ComputedFromRowAlone(source)) {
    return false;
  }
  const auto* term = index
                       .FindExpressionKeys(connector::NormalizedExpression(
                         source, _found->Ids(), _context))
                       .term;
  if (!term) {
    return false;
  }
  SDB_ASSERT(index.FindEntry(term->field));
  key.field_id = term->field;
  key.nullable = true;
  return true;
}

// Every group key resolves to an indexed keyword field: plain columns
// through the projection chain, everything else as a serialized indexed
// expression. Nullable keys form a NULL group the dictionary has no term
// for; the scan synthesizes it from the null-marker field. With grouping
// sets a second nullable key's genuine NULL group would collide with the
// first one's all-NULL group key, so at most one key may be nullable.
bool TsDictFacetPushdown::ResolveKeys() {
  _keys.reserve(_aggr.groups.size());
  for (const auto& group : _aggr.groups) {
    if (group->GetReturnType() != duckdb::LogicalType::VARCHAR) {
      return false;
    }
    TsDictFacetKey key{.source = group->Copy()};
    if (!BindToTarget(key.source) || !ResolveKey(key) ||
        !Index().IsKeywordField(key.field_id) ||
        absl::c_any_of(_keys, [&](const TsDictFacetKey& k) {
          return k.field_id == key.field_id;
        })) {
      return false;
    }
    _keys.push_back(std::move(key));
  }
  return !_multi_set ||
         absl::c_count_if(_keys, std::mem_fn(&TsDictFacetKey::nullable)) <= 1;
}

// count_star always converts; a single-set facet additionally accepts
// count(<front key column>) on a NOT NULL key (it counts NULL rows as
// zero, which only matches sum(term_count) when there are none).
bool TsDictFacetPushdown::AggregatesOk() const {
  for (const auto& expr : _aggr.expressions) {
    if (expr->GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_AGGREGATE) {
      return false;
    }
    auto& agg = irs::utils::downCast<duckdb::BoundAggregateExpression>(*expr);
    if (agg.IsDistinct() || agg.GetFilter() || agg.GetOrderBys()) {
      return false;
    }
    const auto& name = agg.Function().GetName();
    if (name == "count_star") {
      continue;
    }
    if (_multi_set || !NotNull()) {
      return false;
    }
    const auto* ref = SingleColumnRefChild(agg);
    if (name != "count" || !ref) {
      return false;
    }
    if (_found->IdOf(_plan_index.Walk(ref->Binding()).binding) !=
        _keys.front().col_id) {
      return false;
    }
  }
  return true;
}

void TsDictFacetPushdown::EmitScanColumns() {
  _cols.reserve(_aggr.groups.size());
  for (size_t g = 0; g < _aggr.groups.size(); ++g) {
    const auto& key = _keys[g];
    auto& bind_data = _found->Bind();
    auto& req = bind_data.ts_dict.For(key.field_id);
    if (key.col_id != connector::kInvalidColumnId) {
      req.display_id = key.col_id;
    }
    const auto term_column =
      EnsureTsDictColumn(*_found, req, TsDictColumn::Term);
    const auto count_column =
      EnsureTsDictColumn(*_found, req, TsDictColumn::Count);
    req.term_uses |= connector::TsDictTermUses::Full;
    req.nulls = key.nullable;

    auto term_name =
      TsDictColName(bind_data, req.display_id, TsDictColumn::Term);
    auto count_name =
      TsDictColName(bind_data, req.display_id, TsDictColumn::Count);
    const auto anchor = AnyColumn(*_aggr.groups[g]);
    const auto term_binding =
      _plan_index.Expose(_context, anchor, *_found, term_column, term_name,
                         duckdb::LogicalType::VARCHAR);
    const auto count_binding =
      _plan_index.Expose(_context, anchor, *_found, count_column, count_name,
                         duckdb::LogicalType::INTEGER);

    _aggr.groups[g] = std::make_unique<duckdb::BoundColumnRefExpression>(
      duckdb::Identifier{term_name}, duckdb::LogicalType::VARCHAR,
      term_binding);
    _cols.push_back(
      {std::move(term_name), std::move(count_name), count_binding});
  }
}

void TsDictFacetPushdown::CollapseGroupingSets() {
  if (!_multi_set) {
    return;
  }
  duckdb::GroupingSet all;
  for (duckdb::idx_t g = 0; g < _aggr.groups.size(); ++g) {
    all.insert(duckdb::ProjectionIndex{g});
  }
  _aggr.grouping_sets.clear();
  _aggr.grouping_sets.push_back(std::move(all));
}

void TsDictFacetPushdown::RewriteAggregates() {
  irs::containers::ReserveMore(_old_types, _aggr.expressions.size());
  for (auto& expr : _aggr.expressions) {
    _old_types.push_back(expr->GetReturnType());
    std::unique_ptr<duckdb::Expression> child;
    if (_aggr.groups.size() == 1) {
      child = MakeCountRef(0);
    } else {
      auto coalesce = std::make_unique<duckdb::BoundOperatorExpression>(
        duckdb::ExpressionType::OPERATOR_COALESCE,
        duckdb::LogicalType::INTEGER);
      for (size_t g = 0; g < _aggr.groups.size(); ++g) {
        coalesce->GetChildrenMutable().push_back(MakeCountRef(g));
      }
      child = std::move(coalesce);
    }
    expr = BuildTsDictAggregate(_context, "sum", std::move(child));
  }
  _aggr.group_stats.clear();
  _aggr.group_stats.resize(_aggr.groups.size());
  _aggr.ResolveOperatorTypes();
}

void TsDictFacetPushdown::RebuildProjection() {
  if (_old_types.empty()) {
    return;
  }
  const auto ngroups = _aggr.groups.size();
  std::vector<std::unique_ptr<duckdb::Expression>> proj_exprs;
  proj_exprs.reserve(ngroups + _old_types.size());
  proj_exprs.resize(ngroups);
  for (size_t i = 0; i < _old_types.size(); ++i) {
    std::unique_ptr<duckdb::Expression> sum_ref =
      std::make_unique<duckdb::BoundColumnRefExpression>(
        _aggr.expressions[i]->GetReturnType(),
        duckdb::ColumnBinding{_aggr.aggregate_index,
                              duckdb::ProjectionIndex{i}});
    proj_exprs.push_back(duckdb::BoundCastExpression::AddCastToType(
      _context, std::move(sum_ref), _old_types[i]));
  }
  if (duckdb::LogicalProjection::TryInline(
        _parent, std::span{proj_exprs}.subspan(ngroups),
        _aggr.aggregate_index)) {
    return;
  }
  for (size_t g = 0; g < ngroups; ++g) {
    proj_exprs[g] = std::make_unique<duckdb::BoundColumnRefExpression>(
      duckdb::Identifier{_cols[g].term_name}, duckdb::LogicalType::VARCHAR,
      duckdb::ColumnBinding{_aggr.group_index, duckdb::ProjectionIndex{g}});
  }
  const auto proj_index = _binder.GenerateTableIndex();
  duckdb::ColumnBindingReplacer replacer;
  replacer.replacement_bindings.reserve(proj_exprs.size());
  for (size_t g = 0; g < ngroups; ++g) {
    replacer.replacement_bindings.emplace_back(
      duckdb::ColumnBinding{_aggr.group_index, duckdb::ProjectionIndex{g}},
      duckdb::ColumnBinding{proj_index, duckdb::ProjectionIndex{g}});
  }
  for (size_t i = 0; i < _old_types.size(); ++i) {
    replacer.replacement_bindings.emplace_back(
      duckdb::ColumnBinding{_aggr.aggregate_index, duckdb::ProjectionIndex{i}},
      duckdb::ColumnBinding{proj_index, duckdb::ProjectionIndex{ngroups + i}});
  }
  replacer.stop_operator = _plan.get();
  replacer.VisitOperator(_root);

  auto proj = std::make_unique<duckdb::LogicalProjection>(
    proj_index, std::move(proj_exprs));
  irs::containers::ReserveMore(proj->types, proj->expressions.size());
  for (auto& e : proj->expressions) {
    proj->types.push_back(e->GetReturnType());
  }
  proj->children.push_back(std::move(_plan));
  _plan = std::move(proj);
  _plan_index.Add(*_plan);
}

bool StopsEarly(const duckdb::LogicalOperator& op,
                const duckdb::LogicalOperator& source, bool limited = false) {
  if (&op == &source) {
    return limited;
  }
  switch (op.type) {
    case duckdb::LogicalOperatorType::LOGICAL_LIMIT:
      limited = true;
      break;
    case duckdb::LogicalOperatorType::LOGICAL_FILTER:
    case duckdb::LogicalOperatorType::LOGICAL_PROJECTION:
    case duckdb::LogicalOperatorType::LOGICAL_SECURE_VIEW:
      break;
    default:
      limited = false;
  }
  return absl::c_any_of(op.children, [&](const auto& child) {
    return StopsEarly(*child, source, limited);
  });
}

bool TsDictFacetPushdown::ReadsTermsFaster() const {
  static constexpr uint64_t kFewTerms = 256;
  static constexpr uint64_t kMinRowsPerTerm = 4;
  const auto& relation = _found->Bind().relation;
  const auto version = _found->Bind().Read(_context).version;
  uint64_t terms = 0;
  bool has_deletes = false;
  for (const auto& segment : version->Segments()) {
    has_deletes = has_deletes || segment.HasDeletes();
    for (const auto& key : _keys) {
      for (const auto* field : segment.Fields(key.field_id)) {
        terms += field->size();
      }
    }
  }
  const bool reads_source =
    !relation.OnTable() &&
    !absl::c_all_of(_keys, [&](const TsDictFacetKey& key) {
      return IsIncludedColumn(key.col_id, *_found);
    });
  if (!_aggr.removes_duplicates) {
    return reads_source || !(_filters_documents || has_deletes) ||
           terms <= relation.RowGroupSize();
  }
  if (_filters_documents || (has_deletes && StopsEarly(_root, *_plan))) {
    return false;
  }
  if (has_deletes) {
    return terms <= (reads_source ? relation.RowGroupSize() : kFewTerms);
  }
  const uint64_t threads = duckdb::TaskScheduler::QueryThreads(_context);
  return reads_source ||
         terms <= std::max<uint64_t>(STANDARD_VECTOR_SIZE,
                                     version->LiveDocs() /
                                       std::max(kMinRowsPerTerm, threads / 2));
}

bool TsDictFacetPushdown::Convert() {
  if (!_found || _found->GivesOffsets() || !ShapeOk() || !ResolveKeys() ||
      !AggregatesOk() || !WhereOk() ||
      (_aggr.expressions.empty() && !ReadsTermsFaster()) ||
      !AnswersConditionsAbove()) {
    return false;
  }
  EmitScanColumns();
  CollapseGroupingSets();
  RewriteAggregates();
  RebuildProjection();
  return true;
}

bool TryPushdownTsDictFacet(
  std::unique_ptr<duckdb::LogicalOperator>& plan,
  duckdb::optional_ptr<duckdb::LogicalOperator> parent,
  duckdb::LogicalOperator& root, PlanIndex& index, duckdb::LogicalGet& target,
  duckdb::LogicalFilter* where_filter, duckdb::Binder& binder,
  duckdb::ClientContext& context) {
  return TsDictFacetPushdown{plan,   parent,       root,   index,
                             target, where_filter, binder, context}
    .Convert();
}

std::unique_ptr<duckdb::LogicalOperator> CopyTsDictSourceChain(
  duckdb::LogicalOperator& top, duckdb::Binder& binder,
  irs::containers::FlatHashMap<duckdb::TableIndex, duckdb::TableIndex>&
    index_map) {
  if (top.type == duckdb::LogicalOperatorType::LOGICAL_GET) {
    auto& get = irs::utils::downCast<duckdb::LogicalGet>(top);
    if (get.table_filters.HasFilters()) {
      return nullptr;
    }
    auto copy = std::make_unique<duckdb::LogicalGet>(
      binder.GenerateTableIndex(), get.function, get.bind_data->Copy(),
      get.returned_types, get.names, get.virtual_columns);
    copy->GetMutableColumnIds() = get.GetColumnIds();
    index_map.emplace(get.table_index, copy->table_index);
    return copy;
  }
  if (top.children.size() != 1) {
    return nullptr;
  }
  auto child = CopyTsDictSourceChain(*top.children[0], binder, index_map);
  if (!child) {
    return nullptr;
  }
  if (top.type == duckdb::LogicalOperatorType::LOGICAL_FILTER) {
    auto& filter = irs::utils::downCast<duckdb::LogicalFilter>(top);
    if (!filter.projection_map.empty()) {
      return nullptr;
    }
    auto copy = std::make_unique<duckdb::LogicalFilter>();
    irs::containers::ReserveMore(copy->expressions, filter.expressions.size());
    for (const auto& e : filter.expressions) {
      auto expr = e->Copy();
      duckdb::TableBindingReplacer{index_map}.VisitExpression(&expr);
      copy->expressions.push_back(std::move(expr));
    }
    copy->children.push_back(std::move(child));
    return copy;
  }
  if (top.type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& proj = irs::utils::downCast<duckdb::LogicalProjection>(top);
    std::vector<std::unique_ptr<duckdb::Expression>> exprs;
    exprs.reserve(proj.expressions.size());
    for (const auto& e : proj.expressions) {
      auto expr = e->Copy();
      duckdb::TableBindingReplacer{index_map}.VisitExpression(&expr);
      exprs.push_back(std::move(expr));
    }
    auto copy = std::make_unique<duckdb::LogicalProjection>(
      binder.GenerateTableIndex(), std::move(exprs));
    index_map.emplace(proj.table_index, copy->table_index);
    copy->children.push_back(std::move(child));
    return copy;
  }
  return nullptr;
}

// Mixed ts_dict_* + ordinary aggregates over one scan: duplicate the source
// chain for the ordinary aggregates, keep the dict aggregates on the original
// (to be converted to term-dict enumeration by the caller), cross-join the
// two single-row results and restore the original output order.
bool TrySplitMixedTsDictAggregates(
  std::unique_ptr<duckdb::LogicalOperator>& plan,
  duckdb::optional_ptr<duckdb::LogicalOperator> parent,
  duckdb::LogicalOperator& root, PlanIndex& index, duckdb::Binder& binder,
  std::vector<size_t>& ts_dict_calls) {
  auto& aggr = irs::utils::downCast<duckdb::LogicalAggregate>(*plan);
  if (!aggr.groups.empty() || aggr.children.size() != 1) {
    return false;
  }
  irs::containers::FlatHashMap<duckdb::TableIndex, duckdb::TableIndex>
    index_map;
  auto doc_child = CopyTsDictSourceChain(*aggr.children[0], binder, index_map);
  if (!doc_child) {
    return false;
  }
  auto& doc_source = *doc_child;

  const size_t n = aggr.expressions.size();
  std::vector<bool> is_dict(n, false);
  for (const auto i : ts_dict_calls) {
    is_dict[i] = true;
  }
  std::vector<duckdb::LogicalType> out_types;
  out_types.reserve(n);
  for (const auto& e : aggr.expressions) {
    out_types.push_back(e->GetReturnType());
  }

  std::vector<std::unique_ptr<duckdb::Expression>> dict_exprs;
  std::vector<std::unique_ptr<duckdb::Expression>> doc_exprs;
  std::vector<duckdb::idx_t> slot_of(n);
  for (size_t i = 0; i < n; ++i) {
    if (is_dict[i]) {
      slot_of[i] = dict_exprs.size();
      dict_exprs.push_back(std::move(aggr.expressions[i]));
    } else {
      slot_of[i] = doc_exprs.size();
      auto expr = std::move(aggr.expressions[i]);
      duckdb::TableBindingReplacer{index_map}.VisitExpression(&expr);
      doc_exprs.push_back(std::move(expr));
    }
  }
  aggr.expressions = std::move(dict_exprs);
  aggr.types.clear();
  irs::containers::ReserveMore(aggr.types, aggr.expressions.size());
  for (const auto& e : aggr.expressions) {
    aggr.types.push_back(e->GetReturnType());
  }
  ts_dict_calls.resize(aggr.expressions.size());
  std::iota(ts_dict_calls.begin(), ts_dict_calls.end(), size_t{0});

  auto doc_agg = std::make_unique<duckdb::LogicalAggregate>(
    binder.GenerateTableIndex(), binder.GenerateTableIndex(),
    std::move(doc_exprs));
  const auto doc_agg_index = doc_agg->aggregate_index;
  doc_agg->children.push_back(std::move(doc_child));
  irs::containers::ReserveMore(doc_agg->types, doc_agg->expressions.size());
  for (const auto& e : doc_agg->expressions) {
    doc_agg->types.push_back(e->GetReturnType());
  }

  std::vector<std::unique_ptr<duckdb::Expression>> proj_exprs;
  proj_exprs.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    const auto src_index = is_dict[i] ? aggr.aggregate_index : doc_agg_index;
    proj_exprs.push_back(std::make_unique<duckdb::BoundColumnRefExpression>(
      out_types[i],
      duckdb::ColumnBinding{src_index, duckdb::ProjectionIndex{slot_of[i]}}));
  }
  plan =
    duckdb::LogicalCrossProduct::Create(std::move(plan), std::move(doc_agg));
  index.AddTree(doc_source);
  if (duckdb::LogicalProjection::TryInline(parent, proj_exprs,
                                           aggr.aggregate_index)) {
    return true;
  }
  const auto proj_index = binder.GenerateTableIndex();
  duckdb::ColumnBindingReplacer replacer;
  replacer.replacement_bindings.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    replacer.replacement_bindings.emplace_back(
      duckdb::ColumnBinding{aggr.aggregate_index, duckdb::ProjectionIndex{i}},
      duckdb::ColumnBinding{proj_index, duckdb::ProjectionIndex{i}});
  }
  replacer.stop_operator = plan.get();
  replacer.VisitOperator(root);

  auto proj = std::make_unique<duckdb::LogicalProjection>(
    proj_index, std::move(proj_exprs));
  irs::containers::ReserveMore(proj->types, proj->expressions.size());
  for (auto& e : proj->expressions) {
    proj->types.push_back(e->GetReturnType());
  }
  proj->children.push_back(std::move(plan));
  plan = std::move(proj);
  index.Add(*plan);
  return true;
}

bool KeepsFuzzyCaps(const duckdb::LogicalFilter& filter, irs::field_id field,
                    PlannedScan& scan, const PlanIndex& index,
                    duckdb::ClientContext& context);

// A WHERE clause is convertible when every conjunct is claimable by the
// dict scan: same-field predicates (term level or post-filter) and indexed
// @@ document predicates (where level). Otherwise the conversion is dropped
// and the aggregates stay on the document scan.
bool KeywordAggsConvertible(
  std::span<const std::pair<size_t, KeywordDictAgg>> keyword_aggs,
  PlannedScan& target, duckdb::LogicalFilter* filter, const PlanIndex& index,
  duckdb::ClientContext& context) {
  if (!filter) {
    return true;
  }
  const auto field = keyword_aggs.front().second.field_id;
  if (!absl::c_all_of(keyword_aggs, [&](const auto& entry) {
        return entry.second.field_id == field;
      })) {
    return false;
  }
  const irs::containers::FlatHashMap<irs::field_id, size_t> key_by_field{
    {field, 0}};
  for (auto& expr : filter->expressions) {
    if (expr->IsVolatile()) {
      return false;
    }
    EnumFieldRefs refs;
    CollectEnumFieldRefs(*expr, key_by_field, target, refs);
    if (!refs.OnlyField() && !ContainsTSQueryExpr(*expr) &&
        !connector::ContainsIndexOnlyPredicate(*expr)) {
      return false;
    }
  }
  return KeepsFuzzyCaps(*filter, field, target, index, context);
}

// min/max are duplicate-insensitive: the dedup GROUP BY would only bury
// the scan's two-term min/max seek shortcut under a full hash aggregation.
bool IsMinMaxColumnAgg(const std::unique_ptr<duckdb::Expression>& e) {
  if (e->GetExpressionClass() != duckdb::ExpressionClass::BOUND_AGGREGATE) {
    return false;
  }
  const auto& agg = irs::utils::downCast<duckdb::BoundAggregateExpression>(*e);
  const auto& name = agg.Function().GetName();
  return (name == "min" || name == "max") && SingleColumnRefChild(agg);
}

}  // namespace

void PushdownTsDictAggregates(
  std::unique_ptr<duckdb::LogicalOperator>& plan,
  duckdb::optional_ptr<duckdb::LogicalOperator> parent,
  duckdb::LogicalOperator& root, PlanIndex& index, duckdb::Binder& binder,
  duckdb::ClientContext& context) {
  auto& aggr = irs::utils::downCast<duckdb::LogicalAggregate>(*plan);
  std::vector<size_t> ts_dict_calls;
  std::vector<std::pair<size_t, KeywordDictAgg>> keyword_aggs;
  bool other = false;
  const auto [implicit_target, implicit_filter] =
    ImplicitTsDictTarget(aggr, context);
  if (!aggr.groups.empty() && implicit_target &&
      TryPushdownTsDictFacet(plan, parent, root, index, *implicit_target,
                             implicit_filter, binder, context)) {
    return;
  }
  auto* target_scan =
    implicit_target ? index.Scan(implicit_target->table_index) : nullptr;
  SDB_ASSERT(!target_scan || &target_scan->Get() == implicit_target);
  for (size_t i = 0; i < aggr.expressions.size(); ++i) {
    auto& expr = aggr.expressions[i];
    if (expr->GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_AGGREGATE) {
      other = true;
      continue;
    }
    auto& agg = irs::utils::downCast<duckdb::BoundAggregateExpression>(*expr);
    if (connector::IsTsDictFunctionName(
          agg.Function().GetName().GetIdentifierName())) {
      ts_dict_calls.push_back(i);
      continue;
    }
    if (aggr.groups.empty() && target_scan) {
      if (auto match = ClassifyKeywordDictAgg(agg, index, *target_scan)) {
        keyword_aggs.push_back({i, *match});
        continue;
      }
    }
    other = true;
  }

  if (!keyword_aggs.empty() &&
      !KeywordAggsConvertible(keyword_aggs, *target_scan, implicit_filter,
                              index, context)) {
    keyword_aggs.clear();
    other = true;
  }

  // Converting a ts_dict aggregate switches the scan to term-dict rows, which
  // would silently corrupt any sibling aggregate that still expects document
  // rows (count(*) would count terms). Ungrouped mixed aggregates split into
  // two scans instead; grouped ones (or unsupported source shapes) stay
  // rejected.
  if (!ts_dict_calls.empty() && other) {
    if (!TrySplitMixedTsDictAggregates(plan, parent, root, index, binder,
                                       ts_dict_calls)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("ts_dict_* aggregates cannot be combined with other "
                "aggregates over the same scan"),
        ERR_HINT("compute the other aggregates in a separate subquery"));
    }
    keyword_aggs.clear();
    other = false;
  }

  if (!ts_dict_calls.empty() && !aggr.groups.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("ts_dict_* aggregates cannot be combined with GROUP BY"),
      ERR_HINT("compute the ts_dict_* aggregate in a separate subquery"));
  }
  PlannedScan* converted = nullptr;
  const auto* source = TsDictSourceGet(aggr);
  for (const auto i : ts_dict_calls) {
    auto& agg = irs::utils::downCast<duckdb::BoundAggregateExpression>(
      *aggr.expressions[i]);
    aggr.expressions[i] = PushdownTsDictCall(agg, index, source, context);
    converted = index.Scan(source->table_index);
  }

  // Converting an implicit aggregate forces the scan into term-dict
  // enumeration, so it is only safe when every aggregate in the node can be
  // served that way.
  if (!other && !keyword_aggs.empty()) {
    for (const auto& [i, match] : keyword_aggs) {
      const auto alias = aggr.expressions[i]->GetAlias();
      aggr.expressions[i] =
        BuildKeywordTsDictAggregate(match, index, context, alias, *target_scan);
    }
    converted = target_scan;
  }
  if (converted && converted->Bind().ts_dict.requests.size() > 1) {
    for (auto& expr : aggr.expressions) {
      SkipOtherFields(
        irs::utils::downCast<duckdb::BoundAggregateExpression>(*expr));
    }
  }

  const auto only_minmax = absl::c_all_of(aggr.expressions, IsMinMaxColumnAgg);
  if (converted && !only_minmax && !aggr.children.empty()) {
    auto injected =
      InjectTsDictGroupBy(std::move(aggr.children[0]),
                          {aggr.expressions.data(), aggr.expressions.size()},
                          *converted, index, binder, context);
    aggr.children[0] = std::move(injected);
  }
}

namespace {

// Repoint every column reference that resolves to the enumerated field onto the
// term virtual column, so a single same-field predicate the filter builder
// cannot push as a term acceptor still applies as a post-filter over the
// emitted terms (no postings touched -- it filters the dictionary rows).
void RewriteFieldRefsToTerm(std::unique_ptr<duckdb::Expression>& expr,
                            irs::field_id field_id, const PlannedScan& scan,
                            TsDictColumn kind, duckdb::idx_t term_column) {
  const auto& bind_data = scan.Bind();
  duckdb::ExpressionIterator::VisitExpressionClassMutable(
    expr, duckdb::ExpressionClass::BOUND_COLUMN_REF,
    [&](std::unique_ptr<duckdb::Expression>& ref_expr) {
      auto& ref =
        irs::utils::downCast<duckdb::BoundColumnRefExpression>(*ref_expr);
      const auto col_id = scan.IdOf(ref.Binding());
      if (col_id != connector::kInvalidColumnId &&
          bind_data.relation.config->TermField(col_id) == field_id) {
        ref_expr = std::make_unique<duckdb::BoundColumnRefExpression>(
          duckdb::Identifier{TsDictColName(bind_data, field_id, kind)},
          duckdb::LogicalType{SpecOf(kind).type},
          duckdb::ColumnBinding{scan.Get().table_index,
                                duckdb::ProjectionIndex{term_column}});
      }
    });
}

// True if `filter` is a single term-acceptor leaf (ByTerm / ByPrefix /
// ByRange / Levenshtein / Automaton) constraining `field`, i.e. a shape the
// term-dict scan can enumerate directly. null, boolean nodes and other-field
// leaves return false.
template<typename... Fs>
bool IsAcceptorOn(const irs::Filter& filter, irs::field_id field) {
  const auto type = filter.type();
  return ((type == irs::Type<Fs>::id() &&
           irs::utils::downCast<Fs>(filter).field_id() == field &&
           irs::utils::downCast<Fs>(filter).dict().member ==
             irs::DictMember::Strings) ||
          ...);
}

bool IsSingleAcceptor(const irs::Filter& filter, irs::field_id field) {
  return IsAcceptorOn<irs::ByTerm, irs::ByPrefix, irs::ByRange,
                      irs::LevenshteinAutomatonFilter, irs::AutomatonFilter>(
    filter, field);
}

bool IsAcceptorTreeOn(irs::Filter& filter, irs::field_id field) {
  const auto type = filter.type();
  if (type == irs::Type<irs::All>::id() ||
      type == irs::Type<irs::Empty>::id()) {
    return true;
  }
  if (type == irs::Type<irs::BooleanFilter>::id()) {
    // A node's term clauses are leaves of its own rather than children, so
    // the buckets are checked here and `VisitChildren` covers the rest.
    auto& node = irs::utils::downCast<irs::BooleanFilter>(filter);
    size_t clauses = 0;
    // A threshold above one asks for several terms of the field at once, and
    // the enumeration answers about one term at a time.
    bool ok = node.MinShouldMatch() <= 1;
    for (const auto occur : irs::kAllOccur) {
      for (const auto& clause : node.Terms(occur)) {
        ok = ok && clause.field == field &&
             clause.dict.member == irs::DictMember::Strings;
        ++clauses;
      }
    }
    node.VisitChildren([&](irs::Filter::ptr& child, bool) {
      ok = ok && child && IsAcceptorTreeOn(*child, field);
      ++clauses;
    });
    return ok && clauses != 0;
  }
  return IsSingleAcceptor(filter, field);
}

enum class Unclaimable : uint8_t {
  Other,
  IndexOnly,
  Volatile,
};

[[noreturn]] void ThrowUnclaimableTsDictConjunct(size_t nfields,
                                                 Unclaimable reason,
                                                 std::string_view include) {
  const bool multi = nfields > 1;
  const std::string_view rule =
    multi ? "A condition the index can't evaluate must read one stored column"
          : "A condition the index can't evaluate must be a post-filter over "
            "the enumerated field's terms or read one stored column";
  std::string hint;
  if (reason == Unclaimable::IndexOnly) {
    hint =
      "`@@` and its shorthands are evaluated by the index only, and it can't "
      "evaluate this condition.";
  } else if (reason == Unclaimable::Volatile) {
    hint =
      "A condition on a column must give the same result for the same value: "
      "move random(), nextval() and other volatile calls out of it.";
  } else if (!include.empty()) {
    hint = absl::StrCat(rule, ": keep column \"", include,
                        "\" in the index with `INCLUDE`.");
  } else if (multi) {
    hint =
      "scalar term conditions are not supported here; filter in an outer "
      "query over unnest(ts_dict_agg(...))";
  } else {
    hint = absl::StrCat(rule, " without IN, OR or a subquery.");
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(multi ? "multi-field ts_dict_agg() WHERE accepts indexed document "
                    "predicates and keyword term acceptors only"
                  : "ts_dict_agg() WHERE accepts indexed document predicates "
                    "(@@ ts_*, =, IN, LIKE, BETWEEN over indexed columns) "
                    "plus scalar post-filters over the enumerated field's "
                    "terms"),
    ERR_HINT(hint));
}

irs::Filter::ptr ClaimOptimizedConjunct(
  const std::unique_ptr<duckdb::Expression>& conjunct,
  const connector::ColumnGetter& getter,
  const connector::ExpressionGetter& expr_getter,
  irs::containers::FlatHashSet<irs::field_id>& analyzed_fields,
  duckdb::ClientContext& context) {
  auto root = std::make_unique<irs::BooleanFilter>();
  if (!TryClaimIResearchConjunct(*root, conjunct, getter, expr_getter,
                                 context)) {
    return nullptr;
  }
  irs::Filter::ptr one = std::move(root);
  connector::EnsureIncludeSides(*one);
  irs::Optimize(one, {.scored = false,
                      .fuse_seekable_acceptors = true,
                      .analyzed_fields = analyzed_fields});
  return one;
}

bool IsCappedFuzzy(const irs::Filter& filter) {
  return filter.type() == irs::Type<irs::LevenshteinAutomatonFilter>::id() &&
         irs::utils::downCast<irs::LevenshteinAutomatonFilter>(filter)
             .options()
             .max_terms != 0;
}

bool IsCompilableAcceptorOn(irs::Filter& filter, irs::field_id field) {
  return IsAcceptorTreeOn(filter, field) &&
         (IsCappedFuzzy(filter) || filter.CompileTermPredicate());
}

bool KeepsFuzzyCaps(const duckdb::LogicalFilter& filter, irs::field_id field,
                    PlannedScan& scan, const PlanIndex& index,
                    duckdb::ClientContext& context) {
  return WithSearchGetters(scan, context, [&](const SearchGetters& getters) {
    size_t capped = 0;
    return absl::c_all_of(filter.expressions, [&](const auto& condition) {
      if (condition->HasParameter() || !ContainsTSQueryExpr(*condition)) {
        return true;
      }
      auto bound = condition->Copy();
      if (!BindToScan(bound, index, scan.Get().table_index)) {
        return true;
      }
      const auto one =
        ClaimOptimizedConjunct(bound, getters.getter, getters.expr_getter,
                               getters.analyzed_fields, context);
      return !one || !IsAcceptorTreeOn(*one, field) ||
             (IsCompilableAcceptorOn(*one, field) &&
              (!IsCappedFuzzy(*one) || ++capped == 1));
    });
  });
}

bool TsDictFacetPushdown::OverProjection(
  const duckdb::Expression& conjunct) const {
  bool found = false;
  duckdb::ExpressionIterator::VisitExpression<duckdb::BoundColumnRefExpression>(
    conjunct, [&](const duckdb::BoundColumnRefExpression& ref) {
      found |= _plan_index.Projection(ref.Binding().table_index) != nullptr;
    });
  return found;
}

// Dry-runs every WHERE conjunct: it must reference the scan, claim into
// the index, and (in multi-key mode) route to exactly one non-nullable
// enumerated field as a seekable acceptor. A single-key conjunct on the
// key's own terms suppresses the synthesized NULL group, which is only
// sound when the key is NOT NULL anyway.
bool TsDictFacetPushdown::WhereOk() {
  if (!_where) {
    return true;
  }
  bool term_conjunct = false;
  irs::containers::FlatHashMap<irs::field_id, size_t> key_by_field;
  key_by_field.reserve(_keys.size());
  for (size_t k = 0; k < _keys.size(); ++k) {
    key_by_field[_keys[k].field_id] = k;
  }
  const bool claimable =
    WithSearchGetters(*_found, _context, [&](const SearchGetters& getters) {
      auto& [getter, expr_getter, analyzed_fields, column_id] = getters;
      size_t computed_column_filters = 0;
      size_t capped = 0;
      for (const auto& condition : _where->expressions) {
        if (condition->HasParameter() || condition->IsVolatile() ||
            OverProjection(*condition)) {
          return false;
        }
        auto expr = condition->Copy();
        EnumFieldRefs refs;
        if (!BindToTarget(expr)) {
          return false;
        }
        CollectEnumFieldRefs(*expr, key_by_field, *_found, refs);
        if (!refs.any_ref) {
          return false;
        }
        if (!refs.matched_key && !refs.term_virtual && !refs.multi_enum &&
            !ContainsTSQueryExpr(*expr) &&
            !connector::ContainsIndexOnlyPredicate(*expr) &&
            IsIncludedColumn(ColumnFilterTarget(*expr, *_found), *_found)) {
          if (ComputesOverColumn(*expr) && ++computed_column_filters > 1) {
            return false;
          }
          _filters_documents = true;
          continue;
        }
        bool need_acceptor = false;
        auto acceptor_field = _keys.front().field_id;
        if (_keys.size() > 1) {
          if (refs.term_virtual || refs.multi_enum) {
            return false;
          }
          if (refs.matched_key) {
            need_acceptor = !refs.non_enum;
            if (need_acceptor && _keys[*refs.matched_key].nullable) {
              return false;
            }
            acceptor_field = _keys[*refs.matched_key].field_id;
          }
        } else if ((refs.matched_key || refs.term_virtual) && !refs.non_enum) {
          term_conjunct = true;
          if (!ContainsTSQueryExpr(*expr) &&
              !connector::ContainsIndexOnlyPredicate(*expr)) {
            continue;
          }
          need_acceptor = true;
        }
        _filters_documents |= !need_acceptor;
        auto one = ClaimOptimizedConjunct(expr, getter, expr_getter,
                                          analyzed_fields, _context);
        if (!one) {
          return false;
        }
        if (need_acceptor && (!IsCompilableAcceptorOn(*one, acceptor_field) ||
                              (IsCappedFuzzy(*one) && ++capped > 1))) {
          return false;
        }
      }
      return true;
    });
  return claimable && (NotNull() || !term_conjunct);
}

bool TsDictFacetPushdown::AnswersConditionsAbove() const {
  if (_multi_set) {
    return true;
  }
  return WithSearchGetters(
    *_found, _context, [&](const SearchGetters& getters) {
      const auto per_term = [](const auto& getter) {
        return [&](const auto& expr) {
          auto info = getter(expr);
          if (info) {
            info->nullable = false;
          }
          return info;
        };
      };
      const auto fails = [&](this const auto& self,
                             const duckdb::Expression& condition) -> bool {
        if (!ContainsTSQueryExpr(condition) &&
            !connector::ContainsIndexOnlyPredicate(condition)) {
          return false;
        }
        if (condition.GetExpressionType() ==
            duckdb::ExpressionType::CONJUNCTION_AND) {
          return duckdb::ExpressionIterator::AnyChild(condition, self);
        }
        auto bound = condition.Copy();
        if (!BindToTarget(bound) || !SingleReferencedTableIndex(*bound)) {
          return false;
        }
        if (bound->HasParameter() || bound->IsVolatile()) {
          return true;
        }
        const auto terms = ClaimOptimizedConjunct(
          bound, per_term(getters.getter), per_term(getters.expr_getter),
          getters.analyzed_fields, _context);
        return !terms ||
               !IsCompilableAcceptorOn(*terms, _keys.front().field_id);
      };
      return !AnyExpressionOutside(_root, *_plan, fails);
    });
}

// ts_dict_agg() WHERE accepts predicates on the enumerated fields; each
// claimable conjunct must sit on exactly one of them and is routed to that
// field's request. The
// claimable conjuncts are fused and, when the optimizer folds them into ONE
// term acceptor, that acceptor drives the enumeration. Otherwise the most
// selective individually-claimable acceptor (ByTerm > ByTerms > ByPrefix /
// ByRange > automatons) drives and every other claimable conjunct -- single
// acceptors and boolean trees over them alike -- compiles into a term
// predicate checked per emitted term inside the scan; with no driver at all
// the full dictionary is enumerated under the predicates. Scalar same-field
// conjuncts post-filter the emitted term column (single-field mode only: on
// multi-field rows the other fields' term columns are NULL, so a scalar
// post-filter would silently drop them). Cross-field references and
// non-compilable @@ shapes are rejected. Having filters commit before the
// mandatory re-claim validates; a re-claim failure aborts the query, so a
// partially-claimed scan never executes.
// The four execution modes of the where/having model: term-level
// conjuncts drive or predicate the enumeration (having side), the rest
// restrict documents (where side, executed once per segment) or
// post-filter term rows.
enum class TsDictRoute {
  HavingFast,       // term-level acceptor tree -> having_filter
  Where,            // document filter -> where proxy
  PostFilter,       // term-level scalar over the emitted term rows
  FieldPostFilter,  // PostFilter reading the field's column -> term column
  Rejected,
};

// Routes every pushed-down conjunct of a ts_dict scan. Claim() runs the
// phases in order: route each conjunct (term-level claims into a
// per-field having conjunction, document-level into the shared where),
// route what the index didn't claim (single-field term scalars
// post-filter, a read of one column the scan reads filters documents,
// anything else throws), fuse the having trees, re-claim keyword-source
// having conjuncts into where (fusion by origin), publish the where
// proxy, rewrite post-filter refs onto the term column, and drop the
// consumed conjuncts.
class TsDictFilterClaim {
 public:
  TsDictFilterClaim(std::vector<std::unique_ptr<duckdb::Expression>>& filters,
                    PlannedScan& scan, duckdb::ClientContext& context,
                    const SearchGetters& getters)
    : _filters{filters},
      _scan{scan},
      _bind_data{scan.Bind()},
      _owners{scan.Bind().ts_dict},
      _context{context},
      _getters{getters},
      _term_getter{[this](const duckdb::BoundColumnRefExpression& ref) {
        return TermInfo(ref, false);
      }},
      _term_expr_getter{[this](const duckdb::Expression& expr) {
        return RawTerms(_getters.expr_getter(expr), false);
      }},
      _acceptor_getter{[this](const duckdb::BoundColumnRefExpression& ref) {
        return TermInfo(ref, true);
      }},
      _acceptor_expr_getter{[this](const duckdb::Expression& expr) {
        return RawTerms(_getters.expr_getter(expr), true);
      }},
      _routes(filters.size(), TsDictRoute::Rejected),
      _multi_term(filters.size(), false),
      _row_origin(filters.size(), false),
      _having_and(_bind_data.ts_dict.requests.size()),
      _capped(_bind_data.ts_dict.requests.size()),
      _where_and{std::make_unique<irs::BooleanFilter>()} {
    const auto& requests = _bind_data.ts_dict.requests;
    _key_by_field.reserve(requests.size());
    for (size_t r = 0; r < requests.size(); ++r) {
      _key_by_field.try_emplace(requests[r].field_id, r);
    }
  }

  void Claim() {
    RouteConjuncts();
    RouteUnclaimed();
    FuseHaving();
    ReclaimIntoWhere();
    PublishWhere();
    RewritePostFilters();
    DropConsumed();
  }

 private:
  size_t EnumeratedFieldCount() const {
    return _bind_data.ts_dict.requests.size();
  }

  bool Enumerated(irs::field_id field) const {
    return _key_by_field.contains(field);
  }

  template<typename Getter>
  auto Uncapping(const Getter& getter, bool lifts_cap) const {
    return [this, &getter, lifts_cap](const auto& expr) {
      auto info = getter(expr);
      if (!info) {
        return info;
      }
      if (const auto it = _key_by_field.find(info->field_id);
          it != _key_by_field.end() &&
          (lifts_cap ||
           _bind_data.ts_dict.requests[it->second].lifts_fuzzy_cap)) {
        info->levenshtein_max_terms = 0;
      }
      return info;
    };
  }

  void Optimize(irs::Filter::ptr& f, bool fuse_intersections = false) const {
    connector::EnsureIncludeSides(*f);
    irs::Optimize(f, {.scored = false,
                      .fuse_seekable_acceptors = true,
                      .fuse_acceptor_intersections = fuse_intersections,
                      .analyzed_fields = _getters.analyzed_fields});
  }

  // Comparisons over the enumerated column are the explicit ts_dict term
  // surface: they match TERMS (raw tokens) and bypass the doc-level
  // analyzer guards. Everything else on a tokenized field (@@ ts_*,
  // match sugar) stays document-level. Term-virtual refs (outer filters
  // pushed onto the term column) are term-level by construction.
  bool RefsTermLevel(const duckdb::Expression& expr, bool& source_analyzed,
                     bool& multi_tok, bool& source_ref) const {
    if (expr.GetExpressionClass() ==
        duckdb::ExpressionClass::BOUND_COLUMN_REF) {
      const auto& ref =
        irs::utils::downCast<duckdb::BoundColumnRefExpression>(expr);
      const auto col_id = _scan.IdOf(ref.Binding());
      if (IsTermColumn(col_id)) {
        if (const auto term_ref = _owners.Find(_scan, ref.Binding())) {
          multi_tok |= !_bind_data.relation.config->IsKeywordField(
            _bind_data.ts_dict.requests[term_ref->request].field_id);
        }
        return true;
      }
      if (col_id == connector::kInvalidColumnId) {
        return false;
      }
      const auto field = _bind_data.relation.config->TermField(col_id);
      if (!Enumerated(field)) {
        return false;
      }
      const auto type = _bind_data.ColumnTypeById(col_id).id();
      const bool analyzed =
        !_bind_data.relation.config->IsKeywordField(field) ||
        type == duckdb::LogicalTypeId::LIST ||
        type == duckdb::LogicalTypeId::ARRAY;
      source_analyzed |= analyzed;
      multi_tok |= analyzed;
      source_ref = true;
      return true;
    }
    bool term_level = true;
    duckdb::ExpressionIterator::EnumerateChildren(
      expr, [&](const duckdb::Expression& child) {
        term_level = term_level && RefsTermLevel(child, source_analyzed,
                                                 multi_tok, source_ref);
      });
    return term_level;
  }

  std::optional<connector::SearchColumnInfo> RawTerms(
    std::optional<connector::SearchColumnInfo> info, bool acceptor) const {
    if (!info || !Enumerated(info->field_id)) {
      return info;
    }
    if (acceptor) {
      info->nullable = false;
    }
    if (!connector::TermsAreValues(*info)) {
      info->tokenizer.analyzer =
        irs::analysis::TokenizerPool::Lease{new irs::KeywordTokenizer(), {}};
    }
    return info;
  }

  std::optional<connector::SearchColumnInfo> TermInfo(
    const duckdb::BoundColumnRefExpression& ref, bool acceptor) const {
    if (auto info = TermVirtualInfo(ref)) {
      return info;
    }
    return RawTerms(_getters.getter(ref), acceptor);
  }

  std::optional<connector::SearchColumnInfo> TermVirtualInfo(
    const duckdb::BoundColumnRefExpression& ref) const {
    if (!IsTermColumn(_scan.IdOf(ref.Binding()))) {
      return std::nullopt;
    }
    const auto term_ref = _owners.Find(_scan, ref.Binding());
    if (!term_ref) {
      return std::nullopt;
    }
    const auto field = _bind_data.ts_dict.requests[term_ref->request].field_id;
    auto info = MakeSearchColumnInfo(
      field, _bind_data.relation.config->FindEntry(field), ref.GetReturnType(),
      {.analyzer =
         irs::analysis::TokenizerPool::Lease{new irs::KeywordTokenizer(), {}}});
    info.nullable = false;
    return info;
  }

  irs::Filter::ptr ClaimConjunct(std::unique_ptr<duckdb::Expression>& conjunct,
                                 const connector::ColumnGetter& col_getter,
                                 const connector::ExpressionGetter& e_getter,
                                 bool lifts_cap = false) const {
    return ClaimOptimizedConjunct(conjunct, Uncapping(col_getter, lifts_cap),
                                  Uncapping(e_getter, lifts_cap),
                                  _getters.analyzed_fields, _context);
  }

  bool LosesCap(irs::Filter& one) const {
    for (size_t f = 0; f < EnumeratedFieldCount(); ++f) {
      const auto field = _bind_data.ts_dict.requests[f].field_id;
      if (IsAcceptorTreeOn(one, field) &&
          (!IsCompilableAcceptorOn(one, field) ||
           (_capped[f] && IsCappedFuzzy(one)))) {
        return true;
      }
    }
    return false;
  }

  void RouteConjuncts() {
    for (size_t i = 0; i < _filters.size(); ++i) {
      if (_filters[i]->HasParameter()) {
        continue;
      }
      bool source_analyzed = false;
      bool multi_tok = false;
      bool source_ref = false;
      const bool term_level =
        RefsTermLevel(*_filters[i], source_analyzed, multi_tok, source_ref) &&
        (!source_analyzed || connector::IsStrictComparisonShape(*_filters[i]));
      _multi_term[i] = multi_tok;
      _row_origin[i] = source_ref;
      if (!term_level) {
        if (_bind_data.search.filter) {
          continue;
        }
        if (auto one = ClaimConjunct(_filters[i], _getters.getter,
                                     _getters.expr_getter)) {
          _where_and->Add(std::move(one), irs::Occur::Must);
          _routes[i] = TsDictRoute::Where;
        }
        continue;
      }
      auto one =
        ClaimConjunct(_filters[i], _acceptor_getter, _acceptor_expr_getter);
      if (one && LosesCap(*one)) {
        one = ClaimConjunct(_filters[i], _acceptor_getter,
                            _acceptor_expr_getter, true);
      }
      if (!one) {
        continue;
      }
      for (size_t f = 0; f < EnumeratedFieldCount(); ++f) {
        const auto& req = _bind_data.ts_dict.requests[f];
        if (IsCompilableAcceptorOn(*one, req.field_id)) {
          if (req.having_filter ||
              (_bind_data.search.filter && EnumeratedFieldCount() > 1 &&
               _row_origin[i] && !_multi_term[i])) {
            break;
          }
          if (!_having_and[f]) {
            _having_and[f] = std::make_unique<irs::BooleanFilter>();
          }
          _capped[f] = _capped[f] || IsCappedFuzzy(*one);
          _having_and[f]->Add(std::move(one), irs::Occur::Must);
          const bool exact =
            _row_origin[i] || (EnumeratedFieldCount() == 1 && !req.nulls);
          _routes[i] =
            exact ? TsDictRoute::HavingFast : TsDictRoute::PostFilter;
          if (!exact && (ContainsTSQueryExpr(*_filters[i]) ||
                         connector::ContainsIndexOnlyPredicate(*_filters[i]))) {
            _filters[i] = NotNullOf(std::move(_filters[i]));
          }
          break;
        }
      }
    }
  }

  void RouteUnclaimed() {
    const auto& index = *_bind_data.relation.config;
    auto& requests = _bind_data.ts_dict.requests;
    for (size_t i = 0; i < _filters.size(); ++i) {
      const auto& filter = *_filters[i];
      if (_routes[i] != TsDictRoute::Rejected || filter.HasParameter()) {
        continue;
      }
      auto reason = ContainsTSQueryExpr(filter) ||
                        connector::ContainsIndexOnlyPredicate(filter)
                      ? Unclaimable::IndexOnly
                      : Unclaimable::Other;
      std::string include;
      if (reason == Unclaimable::Other) {
        EnumFieldRefs refs;
        CollectEnumFieldRefs(filter, _key_by_field, _scan, refs);
        if (refs.OnlyField() &&
            (EnumeratedFieldCount() == 1 || !refs.matched_key)) {
          _routes[i] = refs.matched_key ? TsDictRoute::FieldPostFilter
                                        : TsDictRoute::PostFilter;
          requests.front().term_uses |= connector::TsDictTermUses::Full;
          continue;
        }
        const bool reads_terms =
          refs.term_virtual ||
          (refs.matched_key &&
           !index.IsKeywordField(requests[*refs.matched_key].field_id));
        if (!reads_terms) {
          const auto col = ColumnFilterTarget(filter, _scan);
          if (IsReadableColumn(col, _scan)) {
            if (!filter.IsVolatile()) {
              continue;
            }
            reason = Unclaimable::Volatile;
          } else if (col <= connector::kMaxRealColumnIdValue) {
            include = _bind_data.DisplayColumnName(col);
          }
        }
      }
      ThrowUnclaimableTsDictConjunct(EnumeratedFieldCount(), reason, include);
    }
  }

  void FuseHaving() {
    for (size_t f = 0; f < EnumeratedFieldCount(); ++f) {
      if (!_having_and[f] || _having_and[f]->Size(irs::Occur::Must) == 0) {
        continue;
      }
      irs::Filter::ptr fused = std::move(_having_and[f]);
      Optimize(fused, true);
      if (fused->type() == irs::Type<irs::BooleanFilter>::id()) {
        auto& children = irs::utils::downCast<irs::BooleanFilter>(*fused)
                           .Bucket(irs::Occur::Must)
                           .filters;
        std::stable_sort(children.begin(), children.end(),
                         [](const auto& lhs, const auto& rhs) {
                           return irs::optimizer::AcceptorRank(*lhs) <
                                  irs::optimizer::AcceptorRank(*rhs);
                         });
      }
      _bind_data.ts_dict.requests[f].having_filter = std::move(fused);
    }
  }

  // A keyword-source conjunct means the row's VALUE (term == value), so
  // with several enumerated fields it MUST also restrict the other
  // fields' documents: its having claim is re-claimed into the shared
  // where filter unconditionally (unfusable -> unservable). Analyzed
  // term-surface conjuncts and term-virtual conjuncts are per-field
  // conditions and never cross fields. With one field the re-claim is a
  // pure optimization (counts per accepted term are unchanged by
  // construction) and only pays off when a where filter already exists.
  // Negations on multi-token fields (analyzed or LIST/ARRAY) never fuse:
  // their doc-level claim means "no token matches", which drops
  // documents holding an accepted token next to a rejected one.
  void ReclaimIntoWhere() {
    const bool had_where = _where_and->Size(irs::Occur::Must) != 0;
    for (size_t i = 0; i < _filters.size(); ++i) {
      if (_routes[i] != TsDictRoute::HavingFast) {
        continue;
      }
      const bool mandatory =
        EnumeratedFieldCount() > 1 && _row_origin[i] && !_multi_term[i];
      if (EnumeratedFieldCount() > 1 && !mandatory) {
        continue;
      }
      if (!mandatory && !had_where) {
        continue;
      }
      auto one = ClaimConjunct(_filters[i], _term_getter, _term_expr_getter);
      if (!one || (_multi_term[i] && irs::ContainsNegation(*one))) {
        if (mandatory) {
          ThrowUnclaimableTsDictConjunct(EnumeratedFieldCount(),
                                         Unclaimable::Other, {});
        }
        continue;
      }
      _where_and->Add(std::move(one), irs::Occur::Must);
    }
  }

  void PublishWhere() {
    if (_where_and->Size(irs::Occur::Must) == 0) {
      return;
    }
    irs::Filter::ptr doc = std::move(_where_and);
    Optimize(doc);
    _bind_data.search.filter = std::move(doc);
  }

  void RewritePostFilters() {
    if (!absl::c_linear_search(_routes, TsDictRoute::FieldPostFilter)) {
      return;
    }
    auto& req = _bind_data.ts_dict.requests.front();
    if (!req.bytes) {
      const auto output = _bind_data.relation.config->ResolveTermType(
        req.field_id, duckdb::LogicalTypeId::VARCHAR);
      if (output != duckdb::LogicalTypeId::VARCHAR) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("ts_dict_agg() WHERE evaluates scalar "
                                "post-filters over text terms only"),
                        ERR_HINT("the column's dictionary produces ",
                                 magic_enum::enum_name(output), " tokens"));
      }
    }
    const auto kind = req.bytes ? TsDictColumn::TermRaw : TsDictColumn::Term;
    const auto term_column = EnsureTsDictColumn(_scan, req, kind);
    for (size_t i = 0; i < _filters.size(); ++i) {
      if (_routes[i] == TsDictRoute::FieldPostFilter) {
        RewriteFieldRefsToTerm(_filters[i], req.field_id, _scan, kind,
                               term_column);
      }
    }
  }

  void DropConsumed() {
    size_t out = 0;
    for (size_t i = 0; i < _filters.size(); ++i) {
      const bool drop = _routes[i] == TsDictRoute::HavingFast ||
                        _routes[i] == TsDictRoute::Where;
      if (!drop) {
        if (out != i) {
          _filters[out] = std::move(_filters[i]);
        }
        ++out;
      }
    }
    _filters.erase(_filters.begin() + out, _filters.end());
  }

  std::vector<std::unique_ptr<duckdb::Expression>>& _filters;
  PlannedScan& _scan;
  connector::ScanBindData& _bind_data;
  const TsDictColumnMap _owners;
  duckdb::ClientContext& _context;
  const SearchGetters& _getters;
  connector::ColumnGetter _term_getter;
  connector::ExpressionGetter _term_expr_getter;
  connector::ColumnGetter _acceptor_getter;
  connector::ExpressionGetter _acceptor_expr_getter;
  std::vector<TsDictRoute> _routes;
  std::vector<bool> _multi_term;
  std::vector<bool> _row_origin;
  std::vector<std::unique_ptr<irs::BooleanFilter>> _having_and;
  std::vector<bool> _capped;
  std::unique_ptr<irs::BooleanFilter> _where_and;
  irs::containers::FlatHashMap<irs::field_id, size_t> _key_by_field;
};

}  // namespace

void ClaimTsDictFilter(
  std::vector<std::unique_ptr<duckdb::Expression>>& filters, PlannedScan& scan,
  duckdb::ClientContext& context) {
  WithSearchGetters(scan, context, [&](const SearchGetters& getters) {
    TsDictFilterClaim{filters, scan, context, getters}.Claim();
    return true;
  });
}

bool IResearchPushdownRemainingFilter(
  duckdb::LogicalGet& get, std::unique_ptr<duckdb::Expression>& filter) {
  if (!irs::utils::downCast<connector::ScanBindData>(*get.bind_data)
         .ts_dict.Active()) {
    return false;
  }
  const PlannedScan scan{get};
  const auto* column = OnlyColumn(*filter);
  if (!column || !IsReadableColumn(ColumnFilterTarget(*filter, scan), scan)) {
    return false;
  }
  const auto column_index = column->Binding().column_index;
  get.table_filters.PushFilter(column_index,
                               std::make_unique<duckdb::ExpressionFilter>(
                                 ColumnFormOf(std::move(filter))));
  return true;
}

}  // namespace sdb::optimizer
