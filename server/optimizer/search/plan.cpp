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

#include "server/optimizer/search/plan.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <array>
#include <cmath>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_type.hpp"
#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/rules/boolean.hpp"
#include "iresearch/search/queries/hnsw.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/execution/index_scan/deferred_check.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/function/scalar/list/vector_function_names.hpp"
#include "server/function/search/search.hpp"
#include "server/function/search/ts_common.hpp"
#include "server/function/search/ts_offsets.hpp"
#include "server/function/search/ts_query_codec.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/search/filter_builder.hpp"
#include "server/optimizer/search/geo_filter_builder.hpp"
#include "server/optimizer/search/plan_common.hpp"
#include "server/optimizer/search/scorer_options.hpp"
#include "server/optimizer/search/ts_dict_plan.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/index/expression.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/top_n.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/storage/index_form.hpp"
#include "server/storage/index_terms.hpp"
#include "server/storage/store.hpp"

namespace sdb::optimizer {

std::optional<duckdb::TableIndex> SingleReferencedTableIndex(
  const duckdb::Expression& expr) {
  irs::containers::FlatHashSet<duckdb::TableIndex> bindings;
  duckdb::LogicalJoin::GetExpressionBindings(expr, bindings);
  if (bindings.size() != 1) {
    return std::nullopt;
  }
  return *bindings.begin();
}

namespace {

connector::ColumnId ColumnIdByName(const connector::ScanBindData& bind_data,
                                   std::string_view name) {
  if (bind_data.view) {
    const auto& names = bind_data.view->column_names;
    const auto it = absl::c_find(names, name);
    return it == names.end() ? connector::kInvalidColumnId
                             : bind_data.columns.ids[it - names.begin()];
  }
  const auto& columns = bind_data.relation.table->columns;
  const auto it = absl::c_find_if(columns, [&](const catalog::Column& column) {
    return column.name == name;
  });
  return it == columns.end() ? connector::kInvalidColumnId
                             : connector::ColumnId{it->storage};
}

struct DeferredClaimBuilder {
  connector::DeferredClaim claim;
  std::map<connector::BindingKey, connector::DeferredColumn> columns;
  const BindingColumnId* column_id = nullptr;
  bool used_expr_getter = false;
  bool declined_parameter = false;

  connector::ColumnGetter Recording(const connector::ColumnGetter& getter) {
    return [this, &getter](const duckdb::BoundColumnRefExpression& ref)
             -> std::optional<connector::SearchColumnInfo> {
      auto info = getter(ref);
      if (info) {
        columns.insert_or_assign(
          connector::MakeBindingKey(ref.Binding()),
          connector::DeferredColumn{.column = (*column_id)(ref),
                                    .column_stored = info->column_stored});
      }
      return info;
    };
  }

  connector::ExpressionGetter Recording(
    const connector::ExpressionGetter& getter) {
    return [this, &getter](const duckdb::Expression& expr)
             -> std::optional<connector::SearchColumnInfo> {
      auto info = getter(expr);
      if (info) {
        used_expr_getter = true;
      }
      return info;
    };
  }
};

bool ParameterShapesConjunction(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONJUNCTION) {
    for (const auto& operand :
         irs::utils::downCast<duckdb::BoundConjunctionExpression>(expr)
           .GetChildren()) {
      if (!operand->HasParameter()) {
        continue;
      }
      if (!duckdb::ExpressionIterator::AnyExpression<
            duckdb::BoundColumnRefExpression>(
            *operand,
            [](const duckdb::BoundColumnRefExpression&) { return true; })) {
        return true;
      }
    }
  }
  return duckdb::ExpressionIterator::AnyChild(expr, ParameterShapesConjunction);
}

bool ReadsColumn(const duckdb::Expression& expr,
                 const duckdb::ColumnBinding& column) {
  return duckdb::ExpressionIterator::AnyExpression<
    duckdb::BoundColumnRefExpression>(
    expr, [&](const duckdb::BoundColumnRefExpression& ref) {
      return ref.Binding() == column;
    });
}

bool ReadsAllColumnsOf(const duckdb::Expression& shaped,
                       const duckdb::Expression& conjunct) {
  return !duckdb::ExpressionIterator::AnyExpression<
    duckdb::BoundColumnRefExpression>(
    conjunct, [&](const duckdb::BoundColumnRefExpression& ref) {
      return !ReadsColumn(shaped, ref.Binding());
    });
}

bool TryClaimIResearchConjunctImpl(
  irs::BooleanFilter& root, const std::unique_ptr<duckdb::Expression>& conjunct,
  const connector::ColumnGetter& getter,
  const connector::ExpressionGetter& expr_getter,
  duckdb::ClientContext& context, connector::FilterScorers* scorers,
  DeferredClaimBuilder* deferred) {
  if (conjunct->HasParameter()) {
    if (!deferred) {
      return false;
    }
    if (ParameterShapesConjunction(*conjunct)) {
      deferred->declined_parameter = true;
      return false;
    }
    auto substituted =
      SubstituteParameters(conjunct->Copy(), /*with_values=*/false);
    if (!substituted) {
      deferred->declined_parameter = true;
      return false;
    }
    try {
      auto shaped = NormalizeClaimShape(context, std::move(substituted));
      connector::FilterScorers shaped_scorers;
      if (!ReadsAllColumnsOf(*shaped, *conjunct) ||
          !connector::MakeConjunctFilter(
            shaped, deferred->Recording(getter), context,
            deferred->Recording(expr_getter), &shaped_scorers) ||
          deferred->used_expr_getter) {
        deferred->declined_parameter = true;
        return false;
      }
    } catch (const irs::SqlError&) {
      deferred->declined_parameter = true;
      return false;
    }
    deferred->claim.conjuncts.push_back(conjunct->Copy());
    return true;
  }
  // A declined conjunct is rolled back by dropping the node it built into:
  // a term clause is sorted into its bucket rather than appended, so there
  // is no suffix of the root to cut back to. The flatten rule folds the node
  // away once the whole request is claimed.
  const connector::ColumnGetter* column_getter = &getter;
  const connector::ExpressionGetter* expression_getter = &expr_getter;
  connector::ColumnGetter recording_columns;
  connector::ExpressionGetter recording_expressions;
  if (deferred) {
    recording_columns = deferred->Recording(getter);
    recording_expressions = deferred->Recording(expr_getter);
    column_getter = &recording_columns;
    expression_getter = &recording_expressions;
  }
  auto node = connector::MakeConjunctFilter(conjunct, *column_getter, context,
                                            *expression_getter, scorers);
  if (!node) {
    return false;
  }
  // Nested, the wrapper hides the root's shape: one holding only negated
  // clauses reads as a node owing itself an include side.
  if (node->Transparent()) {
    node->SpliceInto(root);
  } else {
    root.Add(std::move(node), irs::Occur::Must);
  }
  return true;
}

}  // namespace

bool TryClaimIResearchConjunct(
  irs::BooleanFilter& root, const std::unique_ptr<duckdb::Expression>& conjunct,
  const connector::ColumnGetter& getter,
  const connector::ExpressionGetter& expr_getter,
  duckdb::ClientContext& context, connector::FilterScorers* scorers) {
  return TryClaimIResearchConjunctImpl(root, conjunct, getter, expr_getter,
                                       context, scorers, nullptr);
}

namespace {

const search::ConstraintKey* SingleColumnKey(
  const connector::ScanBindData& scan, connector::ColumnId col_id) {
  if (!scan.relation.OnTable()) {
    return nullptr;
  }
  return irs::FindIf(scan.relation.config->constraint_keys,
                     [&](const search::ConstraintKey& key) {
                       return key.HoldsOneColumn() &&
                              key.columns.front() == col_id;
                     });
}

std::optional<connector::SearchColumnInfo> TermColumnInfo(
  const connector::ScanBindData& scan, duckdb::ClientContext& context,
  connector::ColumnId col_id) {
  auto type = scan.ColumnTypeById(col_id);
  if (type.id() == duckdb::LogicalTypeId::INVALID) {
    return std::nullopt;
  }
  const auto& config = *scan.relation.config;
  const auto term = config.TermField(col_id);
  const auto* info = config.LookupField(term).entry;
  const bool term_dict = info && info->IsTermDict();
  const auto* key = term_dict && connector::term_dict::IsIndexable(type)
                      ? nullptr
                      : SingleColumnKey(scan, col_id);
  auto key_type = key ? key->TypeOfColumn(type) : duckdb::LogicalType{};
  if (!term_dict) {
    if (!key) {
      return std::nullopt;
    }
    return connector::SearchColumnInfo{
      .nullable = true,
      .key_field = key->field,
      .key_type = std::move(key_type),
      .logical_type = std::move(type),
      .tokenizer = {.analyzer = irs::analysis::TokenizerPool::Lease{
                      new irs::KeywordTokenizer(), {}}}};
  }
  auto column_info = MakeSearchColumnInfo(term, info, std::move(type),
                                          config.Acquire(context, term));
  if (scan.relation.Stores(col_id)) {
    column_info.stored = col_id;
  }
  if (key) {
    column_info.key_field = key->field;
    column_info.key_type = std::move(key_type);
  }
  return column_info;
}

std::optional<connector::SearchColumnInfo> ExpressionColumnInfo(
  const search::IndexConfig& config, duckdb::ClientContext& context,
  const search::FormKey* term, irs::field_id stored) {
  if (!term) {
    return std::nullopt;
  }
  auto column_info =
    MakeSearchColumnInfo(term->field, config.FindEntry(term->field), term->type,
                         config.Acquire(context, term->field));
  column_info.stored = stored;
  return column_info;
}

std::optional<connector::SearchColumnInfo> ColumnInfoOf(
  const connector::ScanBindData& scan, duckdb::ClientContext& context,
  connector::ColumnId col_id) {
  if (!scan.relation.StoresExpression(col_id)) {
    return TermColumnInfo(scan, context, col_id);
  }
  const auto& config = *scan.relation.config;
  return ExpressionColumnInfo(
    config, context,
    config.FindExpressionKeys(config.FindKey(col_id)->expression).term, col_id);
}

}  // namespace

bool WithSearchGetters(PlannedScan& scan, duckdb::ClientContext& context,
                       absl::FunctionRef<bool(const SearchGetters&)> fn) {
  const auto& get = scan.Get();
  const auto& bind_data = scan.Bind();
  const auto& config = *bind_data.relation.config;
  const auto table_index = get.table_index;
  const bool table_backed = !bind_data.IsViewBacked();

  irs::containers::FlatHashSet<irs::field_id> analyzed_fields;
  irs::containers::FlatHashMap<connector::ColumnId, bool> not_null_cache;

  const auto column_not_null = [&](connector::ColumnId col_id) {
    const auto [it, inserted] = not_null_cache.try_emplace(col_id, false);
    if (inserted) {
      it->second = bind_data.IsColumnNotNull(col_id);
    }
    return it->second;
  };

  const auto finish_info =
    [&](std::optional<connector::SearchColumnInfo> column_info,
        std::optional<connector::ColumnId> column) {
      if (!column_info) {
        return column_info;
      }
      column_info->column_stored = bind_data.relation.OnTable();
      if (column && table_backed && column_not_null(*column)) {
        column_info->nullable = false;
      }
      const auto& type = column_info->logical_type;
      const bool has_elements = &irs::analysis::ElementType(type) != &type;
      if (has_elements || column_info->tokenizer.analyzer->type() !=
                            irs::Type<irs::KeywordTokenizer>::id()) {
        analyzed_fields.insert(column_info->field_id);
      }
      return column_info;
    };

  const auto index_field = [&](connector::ColumnId col_id)
    -> std::optional<connector::SearchColumnInfo> {
    if (col_id == connector::kInvalidColumnId) {
      return std::nullopt;
    }
    if (bind_data.relation.StoresExpression(col_id)) {
      return finish_info(ColumnInfoOf(bind_data, context, col_id),
                         std::nullopt);
    }
    return finish_info(TermColumnInfo(bind_data, context, col_id), col_id);
  };

  connector::FieldSetGetter field_set = [&](std::string_view name) {
    return index_field(ColumnIdByName(bind_data, name));
  };

  connector::ColumnGetter getter =
    [&](const duckdb::BoundColumnRefExpression& ref)
    -> std::optional<connector::SearchColumnInfo> {
    if (PrimaryColumn(ref.Binding(), get) ==
        connector::kColumnIdentifierTableOid) {
      return connector::SearchColumnInfo{
        .layout = irs::DictLayout::Numeric,
        .logical_type = duckdb::LogicalType::BIGINT,
        .index_fields = &field_set};
    }
    return index_field(scan.IdOf(ref.Binding()));
  };

  connector::ExpressionGetter expr_getter = [&](const duckdb::Expression& expr)
    -> std::optional<connector::SearchColumnInfo> {
    if (!config.HasTermExpressions() ||
        SingleReferencedTableIndex(expr) != table_index) {
      return std::nullopt;
    }
    const auto keys = config.FindExpressionKeys(
      connector::NormalizedExpression(expr, scan.Ids(), context, &config));
    return finish_info(
      ExpressionColumnInfo(
        config, context, keys.term,
        keys.stored ? keys.stored->field : irs::field_limits::invalid()),
      std::nullopt);
  };

  const BindingColumnId column_id =
    [&](const duckdb::BoundColumnRefExpression& ref) -> connector::ColumnId {
    return scan.IdOf(ref.Binding());
  };

  return fn(SearchGetters{getter, expr_getter, analyzed_fields, column_id});
}

irs::field_id ResolveAnnTargetFieldId(const duckdb::Expression& col_arg,
                                      PlannedScan& scan,
                                      duckdb::ClientContext& client_context) {
  const auto table_index = scan.Get().table_index;
  const auto& bind_data = scan.Bind();
  if (col_arg.GetExpressionClass() ==
      duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    const auto& ref =
      irs::utils::downCast<duckdb::BoundColumnRefExpression>(col_arg);
    if (ref.Binding().table_index == table_index) {
      if (const auto id = scan.IdOf(ref.Binding());
          id != connector::kInvalidColumnId) {
        return id;
      }
    }
  }
  if (!bind_data.relation.config->HasExpressionKeys() ||
      SingleReferencedTableIndex(col_arg) != table_index) {
    return irs::field_limits::invalid();
  }
  return bind_data.relation.config->FindFieldIdByExpression(
    connector::NormalizedExpression(col_arg, scan.Ids(), client_context));
}

std::optional<AnnFunctionInfo> GetAnnFunctionInfo(
  const duckdb::BoundFunctionExpression& func) {
  using enum irs::VectorMetric;
  using enum connector::ScoreEmit;
  constexpr auto kAsc = duckdb::OrderType::ASCENDING;
  constexpr auto kDesc = duckdb::OrderType::DESCENDING;
  constexpr AnnFunctionInfo kL2Info{L2Sqr, kAsc, false, SqrtNeg};
  constexpr AnnFunctionInfo kL2SqrInfo{L2Sqr, kAsc, false, ZeroMinus};
  constexpr AnnFunctionInfo kL1Info{L1, kAsc, false, ZeroMinus};
  constexpr AnnFunctionInfo kCosineInfo{Cosine, kAsc, false, OneMinus};
  constexpr AnnFunctionInfo kCosineSimilarityInfo{Cosine, kDesc, false,
                                                  Identity};
  constexpr AnnFunctionInfo kIPInfo{InnerProduct, kDesc, false, Identity};
  constexpr AnnFunctionInfo kNegativeIPInfo{InnerProduct, kAsc, false, Negate};
  constexpr AnnFunctionInfo kL1NormInfo{L1, kAsc, true, ZeroMinus};
  constexpr AnnFunctionInfo kL2NormInfo{L2Sqr, kAsc, true, SqrtNeg};
  constexpr AnnFunctionInfo kMaxSimInfo{InnerProduct, kDesc, false, Identity,
                                        true};
  static const irs::containers::FlatHashMap<std::string_view, AnnFunctionInfo>
    kFunctions{
      {connector::kL2Distance, kL2Info},
      {connector::kL2DistanceOp, kL2Info},
      {"list_distance", kL2Info},
      {"array_distance", kL2Info},
      {connector::kL2SqrDistance, kL2SqrInfo},
      {connector::kL1Distance, kL1Info},
      {connector::kL1DistanceOp, kL1Info},
      {connector::kCosineDistance, kCosineInfo},
      {connector::kCosineDistanceOp, kCosineInfo},
      {"list_cosine_distance", kCosineInfo},
      {"array_cosine_distance", kCosineInfo},
      {connector::kCosineSimilarity, kCosineSimilarityInfo},
      {"list_cosine_similarity", kCosineSimilarityInfo},
      {"array_cosine_similarity", kCosineSimilarityInfo},
      {connector::kIP, kIPInfo},
      {"list_inner_product", kIPInfo},
      {"list_dot_product", kIPInfo},
      {"array_inner_product", kIPInfo},
      {"array_dot_product", kIPInfo},
      {connector::kNegativeIP, kNegativeIPInfo},
      {connector::kNegativeIPDistanceOp, kNegativeIPInfo},
      {"list_negative_inner_product", kNegativeIPInfo},
      {"list_negative_dot_product", kNegativeIPInfo},
      {"array_negative_inner_product", kNegativeIPInfo},
      {"array_negative_dot_product", kNegativeIPInfo},
      {connector::kL1Norm, kL1NormInfo},
      {connector::kL2Norm, kL2NormInfo},
      {"vector_norm", kL2NormInfo},
      {connector::kMaxSim, kMaxSimInfo},
  };
  const auto it =
    kFunctions.find(func.Function().GetName().GetIdentifierName());
  if (it == kFunctions.end()) {
    return std::nullopt;
  }
  for (const auto& type : func.Function().GetArguments()) {
    if (type.id() != duckdb::LogicalTypeId::LIST &&
        type.id() != duckdb::LogicalTypeId::ARRAY) {
      return std::nullopt;
    }
  }
  return it->second;
}

connector::VectorScorerOptions MakeVectorScorer(
  irs::field_id field_id, const AnnFunctionInfo& info, const irs::AnnInfo& ann,
  duckdb::ClientContext& context) {
  connector::VectorScorerOptions vs{
    .field_id = field_id,
    .dims = static_cast<uint32_t>(ann.d),
    .metric = info.metric,
    .score_emit = info.score_emit,
    .natural_order = info.order,
    .quant = ann.quant.kind,
    .ann_id = ann.index_id,
    .nb_bits = ann.quant.nb_bits,
    .kind = ann.kind,
    .ef_construction = ann.ef_construction,
    .posting_size = ann.posting_size,
    .maxsim = info.maxsim,
  };
  connector::RefreshVectorKnobs(vs, context);
  return vs;
}

const duckdb::Expression& PeelArrayToListCast(const duckdb::Expression& expr) {
  return duckdb::BoundCastExpression::BelowCasts(
    expr, [](const auto& cast, const auto& child) {
      const auto& from = child.GetReturnType();
      const auto& to = cast.GetReturnType();
      return from.id() == duckdb::LogicalTypeId::ARRAY &&
             to.id() == duckdb::LogicalTypeId::LIST &&
             duckdb::ArrayType::GetChildType(from) ==
               duckdb::ListType::GetChildType(to);
    });
}

namespace {

bool TryFoldExpression(duckdb::ClientContext& context, duckdb::Expression& expr,
                       duckdb::Value& out) {
  if (const auto* value = duckdb::BoundConstantExpression::TryGet(expr)) {
    out = *value;
    return !out.IsNull();
  }
  if (!expr.IsFoldable()) {
    return false;
  }
  if (!duckdb::ExpressionExecutor::TryEvaluateFoldable(
        context, expr, out, std::numeric_limits<duckdb::idx_t>::max())) {
    return false;
  }
  return !out.IsNull();
}

bool TryFoldQueryVector(duckdb::ClientContext& context,
                        duckdb::Expression& expr, uint32_t dim, bool maxsim,
                        std::vector<float>& out) {
  duckdb::Value folded;
  if (!TryFoldExpression(context, expr, folded)) {
    return false;
  }
  const auto append = [&](const duckdb::Value& vector) {
    if (vector.IsNull()) {
      return false;
    }
    const auto& children = duckdb::ListOrArrayChildren(vector);
    if (children.size() != dim) {
      return false;
    }
    for (const auto& child : children) {
      if (child.IsNull()) {
        return false;
      }
      out.push_back(child.GetValue<float>());
    }
    return true;
  };
  if (!maxsim) {
    out.reserve(dim);
    return append(folded);
  }
  const auto casted =
    folded.DefaultTryCastAs(connector::VectorQueryType(dim, true));
  if (!casted || casted->IsNull()) {
    return false;
  }
  const auto& vectors = duckdb::ListValue::GetChildren(*casted);
  out.reserve(vectors.size() * dim);
  return !vectors.empty() && absl::c_all_of(vectors, append);
}

bool IsScorerFunctionName(std::string_view name) {
  using S = irs::ScorerOptions;
  static const irs::containers::FlatHashSet<std::string_view> kScorerNames{
    S::Bm25::Owner::type_name(),           S::Tfidf::Owner::type_name(),
    S::LmJm::Owner::type_name(),           S::LmDirichlet::Owner::type_name(),
    S::IndriDirichlet::Owner::type_name(), S::Dfi::Owner::type_name(),
    S::RawBoost::Owner::type_name(),       S::RawTf::Owner::type_name(),
    S::RawDL::Owner::type_name(),          S::Idf::Owner::type_name(),
    S::Constant::Owner::type_name(),
  };
  return kScorerNames.contains(name);
}

bool IsScoreColumn(const ScanColumn& column) {
  return column &&
         column.scan->IdOf(column.binding) == connector::kInvertedIndexScoreId;
}

bool StrictOverNull(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION ||
      expr.GetExpressionType() == duckdb::ExpressionType::COMPARE_BETWEEN ||
      irs::utils::downCast<duckdb::BoundFunctionExpression>(expr)
          .Function()
          .GetNullHandling() !=
        duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING) {
    return false;
  }
  return absl::c_any_of(
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expr).GetChildren(),
    [](const auto& child) {
      const auto* value = duckdb::BoundConstantExpression::TryGet(*child);
      return value && value->IsNull();
    });
}

bool TrySetScorer(std::optional<irs::ScorerOptions>& scorer,
                  const duckdb::BoundFunctionExpression& func,
                  std::string_view name) {
  auto extracted = search::ExtractScorerFromBound(func, name);
  if (!extracted) {
    return false;
  }
  if (!scorer) {
    scorer = *extracted;
    return true;
  }
  if (*scorer == *extracted) {
    return true;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("Only one scorer function is allowed per inverted index"),
    ERR_HINT("Use UNION to combine different score functions for the same "
             "inverted index"));
}

struct CallRewrite {
  duckdb::ClientContext& context;
  duckdb::Binder& binder;
  PlanIndex index;
};

const duckdb::BoundColumnRefExpression* AnchorOf(
  const duckdb::BoundFunctionExpression& func) {
  const auto& children = func.GetChildren();
  if (children.empty() || children[0]->GetExpressionClass() !=
                            duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    return nullptr;
  }
  return &irs::utils::downCast<duckdb::BoundColumnRefExpression>(*children[0]);
}

std::unique_ptr<duckdb::Expression> MakeVirtualRef(
  CallRewrite& rewrite, PlannedScan& scan, duckdb::ColumnBinding anchor,
  connector::ColumnId id, const duckdb::LogicalType& type,
  std::string_view name) {
  const auto get_column = scan.Ensure(id, type, name);
  return std::make_unique<duckdb::BoundColumnRefExpression>(
    duckdb::Identifier{name}, type,
    rewrite.index.Expose(rewrite.context, anchor, scan, get_column, name,
                         type));
}

std::unique_ptr<duckdb::Expression> MakeScoreRef(CallRewrite& rewrite,
                                                 PlannedScan& scan,
                                                 duckdb::ColumnBinding anchor) {
  return MakeVirtualRef(rewrite, scan, anchor, connector::kInvertedIndexScoreId,
                        duckdb::LogicalType::FLOAT, connector::kScoreName);
}

std::unique_ptr<duckdb::Expression> PushdownScorerCall(
  duckdb::BoundFunctionExpression& func, CallRewrite& rewrite) {
  const auto* anchor = AnchorOf(func);
  if (!anchor) {
    return nullptr;
  }
  auto* scan = rewrite.index.Column(anchor->Binding()).scan;
  if (!scan) {
    return nullptr;
  }
  auto& ss = scan->Bind();
  if (ss.score.vector) {
    return nullptr;
  }
  const auto& name = func.Function().GetName().GetIdentifierName();
  if (!TrySetScorer(ss.score.text, func, name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(name, "() arguments must be constants"));
  }
  auto ref = MakeScoreRef(rewrite, *scan, anchor->Binding());
  if (!func.GetAlias().empty()) {
    ref->SetAlias(func.GetAlias());
  }
  return ref;
}

std::unique_ptr<duckdb::Expression> PushdownExplainCall(
  duckdb::BoundFunctionExpression& func, CallRewrite& rewrite) {
  const auto* anchor = AnchorOf(func);
  if (!anchor) {
    return nullptr;
  }
  auto* scan = rewrite.index.Column(anchor->Binding()).scan;
  if (!scan) {
    return nullptr;
  }
  auto ref = MakeVirtualRef(
    rewrite, *scan, anchor->Binding(), connector::kInvertedIndexExplainId,
    duckdb::LogicalType::VARIANT(), connector::kExplainName);
  if (!func.GetAlias().empty()) {
    ref->SetAlias(func.GetAlias());
  }
  return ref;
}

std::unique_ptr<duckdb::Expression> PushdownDistanceCall(
  duckdb::BoundFunctionExpression& func, const AnnFunctionInfo& info,
  CallRewrite& rewrite) {
  auto& context = rewrite.context;
  const auto [col_arg, value_arg] =
    [&] -> std::pair<duckdb::Expression*, duckdb::Expression*> {
    if (info.is_norm) {
      if (func.GetChildren().empty() || func.GetChildren()[0]->IsScalar()) {
        return {nullptr, nullptr};
      }
      return {func.GetChildren()[0].get(), nullptr};
    }
    if (func.GetChildren().size() != 2) {
      return {nullptr, nullptr};
    }
    auto& lhs = func.GetChildren()[0];
    auto& rhs = func.GetChildren()[1];
    if (!lhs->IsScalar() && rhs->IsScalar()) {
      return {lhs.get(), rhs.get()};
    }
    if (lhs->IsScalar() && !rhs->IsScalar()) {
      return {rhs.get(), lhs.get()};
    }
    return {nullptr, nullptr};
  }();
  if (!col_arg) {
    return nullptr;
  }
  const auto& column = PeelArrayToListCast(*col_arg);
  if (info.maxsim != connector::IsMultiVector(column.GetReturnType()) ||
      (info.maxsim && col_arg != func.GetChildren()[0].get())) {
    return nullptr;
  }

  const auto anchor_ti = SingleReferencedTableIndex(column);
  if (!anchor_ti) {
    return nullptr;
  }

  const auto* column_ref =
    column.GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF
      ? &irs::utils::downCast<duckdb::BoundColumnRefExpression>(column)
      : nullptr;
  const auto anchor =
    column_ref ? column_ref->Binding()
               : duckdb::ColumnBinding{*anchor_ti, duckdb::ProjectionIndex{0}};
  const auto source = rewrite.index.Column(anchor);
  auto* scan = source.scan;
  if (!scan) {
    return nullptr;
  }
  auto& ss = scan->Bind();
  if (ss.score.text || ss.offsets.Active() || scan->Scored() ||
      scan->GivesOffsets()) {
    return nullptr;
  }

  const auto source_id =
    column_ref ? scan->IdOf(source.binding) : connector::kInvalidColumnId;
  const auto call_field_id =
    source_id != connector::kInvalidColumnId
      ? source_id
      : ResolveAnnTargetFieldId(column, *scan, context);
  if (!irs::field_limits::valid(call_field_id)) {
    return nullptr;
  }
  const auto* ann_info =
    ss.relation.config->FindAnn(call_field_id, info.metric);
  if (!ann_info) {
    return nullptr;
  }

  std::vector<float> call_qvec;
  std::shared_ptr<const duckdb::Expression> call_qexpr;
  if (info.is_norm) {
    call_qvec.assign(ann_info->d, 0.0f);
  } else if (!TryFoldQueryVector(context, *value_arg, ann_info->d, info.maxsim,
                                 call_qvec)) {
    if (!value_arg->HasParameter()) {
      return nullptr;
    }
    call_qexpr = value_arg->Copy();
  }

  if (!ss.score.vector) {
    ss.score.vector = MakeVectorScorer(call_field_id, info, *ann_info, context);
    ss.score.vector->query_vector = std::move(call_qvec);
    ss.score.vector->query_expr = std::move(call_qexpr);
    ss.score.order = info.order;
  } else {
    const auto& vs = *ss.score.vector;
    const bool same_vector =
      call_qexpr ? (vs.query_expr && vs.query_expr->Equals(*call_qexpr))
                 : (!vs.query_expr && vs.query_vector == call_qvec);
    if (vs.field_id != call_field_id || vs.metric != info.metric ||
        vs.score_emit != info.score_emit || !same_vector) {
      return nullptr;
    }
  }

  auto ref = MakeScoreRef(rewrite, *scan, anchor);
  const auto& want_type = func.GetReturnType();
  if (want_type.id() != duckdb::LogicalTypeId::FLOAT) {
    ref = duckdb::BoundCastExpression::AddCastToType(context, std::move(ref),
                                                     want_type);
  }
  if (!func.GetAlias().empty()) {
    ref->SetAlias(func.GetAlias());
  }
  return ref;
}

std::unique_ptr<duckdb::Expression> PushdownOffsetsCall(
  duckdb::BoundFunctionExpression& func, PlanIndex& index,
  duckdb::ClientContext& context) {
  if (func.GetChildren().size() != 1 && func.GetChildren().size() != 2) {
    return nullptr;
  }
  if (func.GetChildren()[0]->GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets() first argument must be a column reference"));
  }
  const auto& col_ref = irs::utils::downCast<duckdb::BoundColumnRefExpression>(
    *func.GetChildren()[0]);

  const auto limit = [&] -> size_t {
    constexpr size_t kDefaultOffsetsLimit = 1 << 12;
    if (func.GetChildren().size() != 2) {
      return kDefaultOffsetsLimit;
    }
    const auto* value =
      duckdb::BoundConstantExpression::TryGet(*func.GetChildren()[1]);
    if (!value) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ts_offsets() second argument must be an integer literal"));
    }
    const auto raw = value->GetValue<int32_t>();
    if (raw < 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ts_offsets() limit must be greater than zero or 0 for no "
                "limit"));
    }
    return raw == 0 ? std::numeric_limits<size_t>::max() : raw;
  }();

  const auto resolved = index.Column(col_ref.Binding());
  if (!resolved) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets(", col_ref.GetAlias().GetIdentifierName(),
              ") requires an inverted index scan in the same sub-query"));
  }
  auto& scan = *resolved.scan;
  auto& search_scan = scan.Bind();

  const auto col_name = [&] -> std::string_view {
    if (const auto& cids = scan.Get().GetColumnIds();
        resolved.binding.column_index.GetIndex() < cids.size()) {
      return scan.Get()
        .GetColumnName(cids[resolved.binding.column_index.GetIndex()])
        .GetIdentifierName();
    }
    return col_ref.GetAlias().GetIdentifierName();
  };

  const auto target_col_id = scan.IdOf(resolved.binding);
  if (target_col_id == connector::kInvalidColumnId) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets(): column '", col_name(), "' not found in table"));
  }

  const auto* config = search_scan.relation.config;
  const auto* col_info = config->FindColumnInfo(target_col_id);
  if (!col_info) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets(): column '", col_name(), "' not found in index"));
  }
  const bool is_text = col_info->HasTextDictionary();
  const bool offs_stored =
    col_info->features.HasFeatures(irs::IndexFeatures::Offs);
  const auto read_field = config->TermField(target_col_id);

  if (is_text && !offs_stored) {
    auto bind = std::make_unique<connector::OffsetsBindData>();
    bind->config = {search_scan.relation.layout, config};
    bind->column_id = read_field;
    bind->limit = limit;
    search_scan.offsets.requests.push_back(
      {.column_id = read_field, .display_id = target_col_id, .limit = limit});
    func.BindInfoMutable() = std::move(bind);
    func.FunctionMutable().SetFunctionCallback(connector::OffsetsScalarFn);
    auto body_expr = std::move(func.GetChildrenMutable()[0]);
    func.GetChildrenMutable().clear();
    func.GetChildrenMutable().emplace_back(
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value{std::string{}}));
    func.GetChildrenMutable().emplace_back(std::move(body_expr));
    return nullptr;
  }

  duckdb::idx_t get_column = duckdb::DConstants::INVALID_INDEX;
  const auto existing = absl::c_find_if(
    search_scan.offsets.requests,
    [&](const auto& req) { return req.column_id == read_field; });
  if (existing != search_scan.offsets.requests.end()) {
    if (existing->limit != limit) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ts_offsets() called multiple times for field '",
                              col_name(), "' with different limits"));
    }
    get_column = scan.GetColumnOf(existing->bind_column);
    SDB_ASSERT(get_column != duckdb::DConstants::INVALID_INDEX);
  }

  const auto col_type = connector::MakeOffsetsType();
  const auto offsets_col_name =
    connector::MakeOffsetsName(search_scan.DisplayColumnName(target_col_id));
  if (get_column == duckdb::DConstants::INVALID_INDEX) {
    const auto appended = scan.Append(connector::kInvertedIndexOffsetsId,
                                      col_type, offsets_col_name);
    get_column = appended.get_column;
    search_scan.offsets.requests.push_back({
      .column_id = read_field,
      .display_id = target_col_id,
      .limit = limit,
      .bind_column = appended.bind_column,
    });
  }
  auto out = std::make_unique<duckdb::BoundColumnRefExpression>(
    duckdb::Identifier{offsets_col_name}, col_type,
    index.Expose(context, col_ref.Binding(), scan, get_column, offsets_col_name,
                 col_type));
  out->SetAlias(func.GetAlias());
  return out;
}

bool PushdownStoredExpression(std::unique_ptr<duckdb::Expression>& expr,
                              const duckdb::LogicalOperator& op,
                              PlanIndex& index,
                              duckdb::ClientContext& context) {
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF ||
      expr->IsFoldable() || !expr->IsConsistent() || expr->HasParameter() ||
      !connector::ComputedFromRowAlone(*expr)) {
    return false;
  }
  const auto table_index = SingleReferencedTableIndex(*expr);
  if (!table_index) {
    return false;
  }
  auto* scan = index.Scan(*table_index);
  if (!scan || scan->Get().table_index != *table_index) {
    return false;
  }
  auto& bind_data = scan->Bind();
  const auto& config = *bind_data.relation.config;
  if (bind_data.ts_dict.Active() ||
      !config.StoresExpressionOf(expr->GetReturnType()) ||
      index.NullPadded(op, *scan)) {
    return false;
  }
  const auto* stored = config
                         .FindExpressionKeys(connector::NormalizedExpression(
                           *expr, scan->Ids(), context))
                         .stored;
  if (!stored || stored->type != expr->GetReturnType()) {
    return false;
  }
  const std::string text{config.ExpressionText(stored->field)};
  const auto get_column = scan->Ensure(stored->field, stored->type, text);
  auto out = std::make_unique<duckdb::BoundColumnRefExpression>(
    duckdb::Identifier{text}, stored->type,
    duckdb::ColumnBinding{*table_index, duckdb::ProjectionIndex{get_column}});
  out->SetAlias(expr->GetAlias());
  expr = std::move(out);
  return true;
}

bool MarkTextCalls(const duckdb::Expression& expr, PlanIndex& index) {
  bool marked = false;
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    const auto& func =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
    const auto& name = func.Function().GetName().GetIdentifierName();
    const bool offsets = name == connector::kOffsets;
    const bool scores = IsScorerFunctionName(name);
    marked = offsets || scores || name == connector::kExplain ||
             GetAnnFunctionInfo(func);
    const auto* anchor = offsets || scores ? AnchorOf(func) : nullptr;
    if (auto* scan = anchor ? index.Column(anchor->Binding()).scan : nullptr) {
      offsets ? scan->MarkOffsets() : scan->MarkScored();
    }
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) {
      marked |= MarkTextCalls(child, index);
    });
  return marked;
}

bool MarkTextCalls(const duckdb::LogicalOperator& op, PlanIndex& index) {
  bool marked = false;
  for (const auto& child : op.children) {
    marked |= MarkTextCalls(*child, index);
  }
  duckdb::LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<duckdb::Expression>* expr) {
      marked |= MarkTextCalls(**expr, index);
    });
  return marked;
}

void RewriteCallInExpr(std::unique_ptr<duckdb::Expression>& expr,
                       const duckdb::LogicalOperator& op,
                       CallRewrite& rewrite) {
  if (!expr) {
    return;
  }
  auto& index = rewrite.index;
  if (index.StoresExpressions() &&
      PushdownStoredExpression(expr, op, index, rewrite.context)) {
    return;
  }
  const auto cls = expr->GetExpressionClass();
  if (cls == duckdb::ExpressionClass::BOUND_FUNCTION) {
    auto& func = irs::utils::downCast<duckdb::BoundFunctionExpression>(*expr);
    const auto& name = func.Function().GetName().GetIdentifierName();
    const bool explain = name == connector::kExplain;
    const bool scores = explain || IsScorerFunctionName(name);
    if (scores || name == connector::kOffsets) {
      if (const auto* anchor = AnchorOf(func);
          (scores && StrictOverNull(func)) ||
          (anchor && index.Emptied(anchor->Binding()))) {
        expr = std::make_unique<duckdb::BoundConstantExpression>(
          duckdb::Value{func.GetReturnType()});
        return;
      }
    }
    if (scores) {
      if (auto repl = explain ? PushdownExplainCall(func, rewrite)
                              : PushdownScorerCall(func, rewrite)) {
        expr = std::move(repl);
        return;
      }
      // Native scans cannot materialize the tableoid argument, so the
      // runtime stub would never be reached; raise its error here.
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(name,
                              "() requires an inverted index scan in the same "
                              "sub-query"));
    } else if (name == connector::kOffsets) {
      if (auto repl = PushdownOffsetsCall(func, index, rewrite.context)) {
        expr = std::move(repl);
        return;
      }
    } else if (auto info = GetAnnFunctionInfo(func)) {
      if (auto repl = PushdownDistanceCall(func, *info, rewrite)) {
        expr = std::move(repl);
        return;
      }
    }
  } else if (cls == duckdb::ExpressionClass::BOUND_WINDOW) {
    const auto& window =
      irs::utils::downCast<duckdb::BoundWindowExpression>(*expr);
    const auto& aggregate = window.AggregateFunction();
    if (aggregate && connector::IsTsDictFunctionName(
                       aggregate->GetName().GetIdentifierName())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(aggregate->GetName().GetIdentifierName(),
                "() cannot be used as a window function"),
        ERR_HINT("use it as a plain aggregate over an inverted index scan"));
    }
  } else if (cls == duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    auto& ref = irs::utils::downCast<duckdb::BoundColumnRefExpression>(*expr);
    if (index.AnyScan() && !ref.GetAlias().empty() &&
        IsScoreColumn(index.Column(ref.Binding()))) {
      ref.SetAlias({});
    }
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
      RewriteCallInExpr(child, op, rewrite);
    });
}

void ReuseExistingScoreColumn(duckdb::Expression& order_expr,
                              PlanIndex& index) {
  if (order_expr.GetExpressionType() !=
      duckdb::ExpressionType::BOUND_COLUMN_REF) {
    return;
  }
  auto& ref =
    irs::utils::downCast<duckdb::BoundColumnRefExpression>(order_expr);
  const auto* proj = index.Projection(ref.Binding().table_index);
  if (!proj) {
    return;
  }
  const auto idx = ref.Binding().column_index.GetIndex();
  if (idx >= proj->expressions.size() ||
      proj->expressions[idx]->GetExpressionType() !=
        duckdb::ExpressionType::BOUND_COLUMN_REF) {
    return;
  }
  const auto binding = irs::utils::downCast<duckdb::BoundColumnRefExpression>(
                         *proj->expressions[idx])
                         .Binding();
  if (!IsScoreColumn(index.Column(binding))) {
    return;
  }
  for (duckdb::idx_t j = 0; j < idx; ++j) {
    const auto& e = *proj->expressions[j];
    if (e.GetExpressionType() == duckdb::ExpressionType::BOUND_COLUMN_REF &&
        irs::utils::downCast<duckdb::BoundColumnRefExpression>(e).Binding() ==
          binding) {
      ref.BindingMutable().column_index = duckdb::ProjectionIndex{j};
      return;
    }
  }
}

// The column that the rows of a projection are sorted by first
std::optional<size_t> SortKeyAbove(
  duckdb::optional_ptr<duckdb::LogicalOperator> parent) {
  if (!parent ||
      parent->type != duckdb::LogicalOperatorType::LOGICAL_ORDER_BY) {
    return std::nullopt;
  }
  const auto& key =
    *irs::utils::downCast<duckdb::LogicalOrder>(*parent).orders[0].expression;
  if (key.GetExpressionType() != duckdb::ExpressionType::BOUND_COLUMN_REF) {
    return std::nullopt;
  }
  return irs::utils::downCast<duckdb::BoundColumnRefExpression>(key)
    .Binding()
    .column_index.GetIndex();
}

void RewriteSearchCalls(std::unique_ptr<duckdb::LogicalOperator>& plan,
                        duckdb::optional_ptr<duckdb::LogicalOperator> parent,
                        std::unique_ptr<duckdb::LogicalOperator>& root,
                        CallRewrite& rewrite) {
  for (auto& child : plan->children) {
    RewriteSearchCalls(child, *plan, root, rewrite);
  }

  const auto& op = *plan;
  switch (plan->type) {
    case duckdb::LogicalOperatorType::LOGICAL_PROJECTION: {
      // A scan gives one distance. A LIMIT needs the one that sorts the rows.
      const auto key = SortKeyAbove(parent);
      if (key) {
        RewriteCallInExpr(plan->expressions[*key], op, rewrite);
      }
      for (size_t i = 0; i != plan->expressions.size(); ++i) {
        if (i != key) {
          RewriteCallInExpr(plan->expressions[i], op, rewrite);
        }
      }
      break;
    }
    case duckdb::LogicalOperatorType::LOGICAL_FILTER:
    case duckdb::LogicalOperatorType::LOGICAL_WINDOW:
      for (auto& e : plan->expressions) {
        RewriteCallInExpr(e, op, rewrite);
      }
      break;
    case duckdb::LogicalOperatorType::LOGICAL_ORDER_BY:
      for (auto& o : irs::utils::downCast<duckdb::LogicalOrder>(*plan).orders) {
        RewriteCallInExpr(o.expression, op, rewrite);
        if (rewrite.index.AnyScan()) {
          ReuseExistingScoreColumn(*o.expression, rewrite.index);
        }
      }
      break;
    case duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      PushdownTsDictAggregates(plan, parent, *root, rewrite.index,
                               rewrite.binder, rewrite.context);
      if (plan->type ==
          duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        for (auto& g :
             irs::utils::downCast<duckdb::LogicalAggregate>(*plan).groups) {
          RewriteCallInExpr(g, op, rewrite);
        }
        for (auto& e : plan->expressions) {
          RewriteCallInExpr(e, op, rewrite);
        }
      }
      break;
    case duckdb::LogicalOperatorType::LOGICAL_UNNEST:
      CollapseTsDictUnnest(plan, parent, *root, rewrite.index);
      break;
    default:
      break;
  }
}

// Resolves the column reference on one side of a comparison, under an optional
// cast and an optional unary negation (`-(col)`). `negated` reports whether the
// negation was present -- the caller folds it into the comparison.
std::optional<duckdb::ColumnBinding> ScoreSideBinding(
  const duckdb::Expression& side, bool& negated) {
  using duckdb::BoundCastExpression;
  negated = false;
  const auto* e =
    &BoundCastExpression::BelowCasts(side, BoundCastExpression::WidensFloat);
  if (e->GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    const auto& fn = irs::utils::downCast<duckdb::BoundFunctionExpression>(*e);
    if (fn.Function().GetName() == "-" && fn.GetChildren().size() == 1) {
      negated = true;
      e = &BoundCastExpression::BelowCasts(*fn.GetChildren()[0],
                                           BoundCastExpression::WidensFloat);
    }
  }
  if (e->GetExpressionClass() != duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    return std::nullopt;
  }
  return irs::utils::downCast<duckdb::BoundColumnRefExpression>(*e).Binding();
}

std::optional<float> RadiusOf(double bound, bool inclusive) {
  constexpr auto kInfinity = std::numeric_limits<float>::infinity();
  auto radius = static_cast<float>(bound);
  if (inclusive ? radius > bound : radius < bound) {
    radius = std::nextafter(radius, inclusive ? -kInfinity : kInfinity);
  }
  if (radius == std::numeric_limits<float>::max()) {
    return std::nullopt;
  }
  return radius;
}

bool TryClaimAnnRange(std::vector<std::unique_ptr<duckdb::Expression>>& filters,
                      const PlannedScan& planned,
                      duckdb::ClientContext& context) {
  auto& scan = planned.Bind();
  if (!scan.score.vector ||
      scan.score.vector->natural_order != duckdb::OrderType::ASCENDING ||
      scan.score.vector->radius != std::numeric_limits<float>::max()) {
    return false;
  }

  for (duckdb::idx_t i = 0; i < filters.size(); ++i) {
    auto& expr = *filters[i];
    if (!duckdb::BoundComparisonExpression::IsComparison(expr)) {
      continue;
    }
    auto& cmp = irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
    auto op = cmp.GetExpressionType();
    if (op != duckdb::ExpressionType::COMPARE_LESSTHAN &&
        op != duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO &&
        op != duckdb::ExpressionType::COMPARE_GREATERTHAN &&
        op != duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
      continue;
    }
    auto& cmp_left = duckdb::BoundComparisonExpression::LeftMutable(cmp);
    auto& cmp_right = duckdb::BoundComparisonExpression::RightMutable(cmp);

    // Find the side that resolves to the score column (bare or `-(score)`); the
    // other side is the bound.
    const auto is_score = [&](const std::optional<duckdb::ColumnBinding>& b) {
      return b && planned.IdOf(*b) == connector::kInvertedIndexScoreId;
    };
    bool negated = false;
    bool score_on_left = true;
    duckdb::Expression* const_side = cmp_right.get();
    auto binding = ScoreSideBinding(*cmp_left, negated);
    if (!is_score(binding)) {
      score_on_left = false;
      const_side = cmp_left.get();
      binding = ScoreSideBinding(*cmp_right, negated);
      if (!is_score(binding)) {
        continue;
      }
    }

    duckdb::Value bound_value;
    if (!TryFoldExpression(context, *const_side, bound_value)) {
      continue;
    }
    const auto bound_type = bound_value.type().id();
    if (bound_value.IsNull() || (bound_type != duckdb::LogicalTypeId::FLOAT &&
                                 bound_type != duckdb::LogicalTypeId::DOUBLE)) {
      continue;
    }
    auto bound = bound_value.GetValue<double>();
    if (std::isnan(bound)) {
      continue;
    }

    // Normalize to `score <op> radius` (score = the raw vector distance): put
    // the score on the left, then fold away a `-(score)` wrapper. A radius is
    // an upper bound on the distance; a lower bound stays a residual filter
    // (the scan evaluates it in user-facing space).
    if (!score_on_left) {
      op = duckdb::FlipComparisonExpression(op);
    }
    if (negated) {
      op = duckdb::FlipComparisonExpression(op);
      bound = -bound;
    }
    const bool inclusive =
      op == duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO;
    if (op != duckdb::ExpressionType::COMPARE_LESSTHAN && !inclusive) {
      continue;
    }
    const auto radius = RadiusOf(bound, inclusive);
    if (!radius) {
      continue;
    }
    scan.score.vector->radius = *radius;
    scan.score.vector->radius_inclusive = inclusive;
    filters.erase(filters.begin() + i);
    return true;
  }
  return false;
}

bool ClaimSearchConjuncts(
  std::vector<std::unique_ptr<duckdb::Expression>>& filters,
  connector::ScanBindData& scan, const SearchGetters& getters,
  duckdb::ClientContext& context, bool keep_column_forms) {
  auto& [getter, expr_getter, analyzed_fields, column_id] = getters;

  auto root_and = std::make_unique<irs::BooleanFilter>();
  bool any_claimed = false;
  connector::FilterScorers filter_scorers;
  DeferredClaimBuilder deferred;
  deferred.column_id = &column_id;
  DeferredClaimBuilder* const deferred_ptr =
    scan.ts_dict.Active() || scan.offsets.Active() ? nullptr : &deferred;
  const auto stored_row = [&](const duckdb::Expression& conjunct)
    -> std::optional<connector::RowFilter> {
    auto form = RowFormOf(conjunct);
    if (!form) {
      return std::nullopt;
    }
    connector::RowFilter row;
    for (const auto* ref : form->columns) {
      const auto info = getter(*ref);
      if (!info || !info->column_stored) {
        return std::nullopt;
      }
      row.columns.push_back(column_id(*ref));
      row.types.push_back(ref->GetReturnType());
    }
    row.filter =
      std::make_shared<duckdb::ExpressionFilter>(std::move(form->expr));
    return row;
  };
  std::vector<std::unique_ptr<duckdb::Expression>> claimed;
  const auto claim = [&](bool far_shapes) {
    for (size_t i = 0; i < filters.size();) {
      const bool is_far =
        !connector::FindsNearShapes(*filters[i]).value_or(true);
      if (is_far == far_shapes && TryClaimIResearchConjunctImpl(
                                    *root_and, filters[i], getter, expr_getter,
                                    context, &filter_scorers, deferred_ptr)) {
        any_claimed = true;
        if (!filters[i]->HasParameter()) {
          claimed.push_back(std::move(filters[i]));
        }
        std::swap(filters[i], filters.back());
        filters.pop_back();
      } else {
        ++i;
      }
    }
  };
  claim(/*far_shapes=*/false);
  const bool finds_near = absl::c_any_of(claimed, [](const auto& filter) {
    return connector::FindsNearShapes(*filter).value_or(false);
  });
  if (!finds_near || !scan.relation.OnTable()) {
    claim(/*far_shapes=*/true);
  }
  const bool deferring = !deferred.claim.conjuncts.empty();
  if (deferred.declined_parameter || (deferring && deferred.used_expr_getter)) {
    scan.plan_cache.declined_parameter = true;
  }
  if (!any_claimed) {
    return false;
  }
  if (deferring && !deferred.used_expr_getter) {
    deferred.claim.conjuncts.append_range(std::views::as_rvalue(claimed));
    deferred.claim.columns = std::make_shared<
      const std::map<connector::BindingKey, connector::DeferredColumn>>(
      std::move(deferred.columns));
    deferred.claim.analyzed_fields.insert(analyzed_fields.begin(),
                                          analyzed_fields.end());
    scan.plan_cache.deferred = std::move(deferred.claim);
  }
  if (!deferring && keep_column_forms) {
    std::vector<connector::RowFilter> duals;
    std::vector<std::unique_ptr<duckdb::Expression>> index_only;
    for (auto& c : claimed) {
      if (auto row = stored_row(*c)) {
        duals.push_back(std::move(*row));
      } else {
        index_only.push_back(std::move(c));
      }
    }
    if (!duals.empty()) {
      auto rest = std::make_unique<irs::BooleanFilter>();
      connector::FilterScorers rest_scorers;
      for (const auto& c : index_only) {
        const bool reclaimed = TryClaimIResearchConjunctImpl(
          *rest, c, getter, expr_getter, context, &rest_scorers, nullptr);
        SDB_ENSURE(reclaimed);
      }
      if (!rest->Empty()) {
        irs::Filter::ptr filter = std::move(rest);
        connector::EnsureIncludeSides(*filter);
        irs::Optimize(filter,
                      {.scored = false, .analyzed_fields = analyzed_fields});
        scan.search.index_only = std::move(filter);
      }
      scan.search.duals = std::move(duals);
    }
  }

  const bool has_clauses = !root_and->Empty();
  irs::Filter::ptr root = std::move(root_and);
  connector::EnsureIncludeSides(*root);
  const auto scorer =
    scan.score.text ? search::MakeScorer(*scan.score.text) : nullptr;
  irs::OptimizeContext optimize{.scored = static_cast<bool>(scan.score.text),
                                .analyzed_fields = std::move(analyzed_fields),
                                .scorer = scorer.get()};
  irs::Deferral deferral{.segments = scan.Read(context).version->Segments()};
  if (scan.DefersChecks()) {
    optimize.deferral = &deferral;
  }
  if (has_clauses) {
    irs::Optimize(root, optimize);
  }
  scan.SetFilter(std::move(root));
  scan.search.deferred = connector::MakeChecks(std::move(deferral));

  scan.search.filter_scorers = std::move(filter_scorers);
  return true;
}

void RewriteSearchCallsToColumnRefs(
  duckdb::OptimizerPassInput& input,
  std::unique_ptr<duckdb::LogicalOperator>& plan) {
  CallRewrite rewrite{
    .context = input.context,
    .binder = input.optimizer.binder,
    .index = PlanIndex{*plan},
  };
  if (rewrite.index.AnyScan() && MarkTextCalls(*plan, rewrite.index)) {
    duckdb::LogicalOperatorVisitor::ClearProjectionMaps(*plan);
  }
  RewriteSearchCalls(plan, nullptr, plan, rewrite);
}

bool HasRowOffsets(duckdb::LogicalOperator& op) {
  if (const auto* bind = SearchBindOf(op);
      bind && absl::c_any_of(bind->offsets.requests, [](const auto& request) {
        return request.bind_column == duckdb::DConstants::INVALID_INDEX;
      })) {
    return true;
  }
  return absl::c_any_of(
    op.children, [](const auto& child) { return HasRowOffsets(*child); });
}

void GiveOffsetsTheirFilter(duckdb::Expression& expr, PlanIndex& index) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    auto& func = irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
    if (func.Function().GetName().GetIdentifierName() == connector::kOffsets &&
        func.BindInfo() && func.GetChildren().size() == 2 &&
        func.GetChildren()[1]->GetExpressionClass() ==
          duckdb::ExpressionClass::BOUND_COLUMN_REF) {
      auto& bind = irs::utils::downCast<connector::OffsetsBindData>(
        *func.BindInfoMutable());
      const auto column =
        index.Column(irs::utils::downCast<duckdb::BoundColumnRefExpression>(
                       *func.GetChildren()[1])
                       .Binding());
      if (!bind.IsStandalone() && column) {
        bind.filter = column.scan->Bind().search.filter;
      }
    }
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    expr,
    [&](duckdb::Expression& child) { GiveOffsetsTheirFilter(child, index); });
}

void GiveOffsetsTheirFilter(duckdb::LogicalOperator& op, PlanIndex& index) {
  for (auto& child : op.children) {
    GiveOffsetsTheirFilter(*child, index);
  }
  duckdb::LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<duckdb::Expression>* expr) {
      GiveOffsetsTheirFilter(**expr, index);
    });
}

void DropRowOrder(duckdb::LogicalOperator& op, bool sampled) {
  using Type = duckdb::LogicalOperatorType;
  if (const auto* bind = SearchBindOf(op);
      bind && (sampled || bind->ts_dict.Active() || bind->score.vector)) {
    irs::utils::downCast<duckdb::LogicalGet>(op)
      .function.order_preservation_type =
      duckdb::OrderPreservationType::NO_ORDER;
  }
  const bool children_sampled =
    op.type == Type::LOGICAL_SAMPLE ||
    (sampled &&
     (op.type == Type::LOGICAL_PROJECTION || op.type == Type::LOGICAL_FILTER));
  for (auto& child : op.children) {
    DropRowOrder(*child, children_sampled);
  }
}

void FinishSearchScans(duckdb::OptimizerPassInput&,
                       std::unique_ptr<duckdb::LogicalOperator>& plan) {
  LimitTsDictEnumerations(*plan);
  DropRowOrder(*plan, false);
  if (HasRowOffsets(*plan)) {
    PlanIndex index{*plan};
    GiveOffsetsTheirFilter(*plan, index);
  }
}

bool StoredColumn(const duckdb::LogicalGet& get,
                  const connector::ScanBindData& bind_data,
                  const duckdb::ColumnBinding& binding) {
  const auto& column_ids = get.GetColumnIds();
  if (binding.table_index != get.table_index ||
      binding.column_index >= column_ids.size()) {
    return false;
  }
  const auto& column_index = column_ids[binding.column_index];
  if (column_index.HasChildren()) {
    return false;
  }
  const auto col_idx = column_index.GetPrimaryIndex();
  if (col_idx >= bind_data.columns.ids.size()) {
    return false;
  }
  const auto col_id = bind_data.columns.ids[col_idx];
  if (col_id > connector::kMaxRealColumnIdValue) {
    return false;
  }
  return bind_data.relation.Stores(col_id);
}

bool CallsSearchStub(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION &&
      connector::IsSearchStub(
        irs::utils::downCast<duckdb::BoundFunctionExpression>(expr))) {
    return true;
  }
  return duckdb::ExpressionIterator::AnyChild(
    expr,
    [](const duckdb::Expression& child) { return CallsSearchStub(child); });
}

bool ColumnEvaluable(const duckdb::LogicalGet& get,
                     const connector::ScanBindData& bind_data,
                     const duckdb::Expression& expr) {
  return duckdb::ExpressionIterator::AllExpression<
           duckdb::BoundColumnRefExpression>(
           expr,
           [&](const duckdb::BoundColumnRefExpression& ref) {
             return StoredColumn(get, bind_data, ref.Binding());
           }) &&
         !CallsSearchStub(expr);
}

std::vector<duckdb::ColumnBinding> DistinctColumns(
  const duckdb::Expression& expr) {
  std::vector<duckdb::ColumnBinding> bindings;
  duckdb::CollectColumns(expr, bindings);
  std::vector<duckdb::ColumnBinding> columns;
  for (const auto& b : bindings) {
    if (absl::c_find(columns, b) == columns.end()) {
      columns.push_back(b);
    }
  }
  return columns;
}

std::shared_ptr<const irs::Filter> BuildIndexLeaf(
  const duckdb::Expression& expr, const SearchGetters& getters,
  duckdb::ClientContext& context) {
  const auto copy = expr.Copy();
  connector::FilterScorers scorers;
  auto node = connector::MakeConjunctFilter(copy, getters.getter, context,
                                            getters.expr_getter, &scorers);
  if (!node || !scorers.empty()) {
    return nullptr;
  }
  irs::Filter::ptr root = std::move(node);
  connector::EnsureIncludeSides(*root);
  irs::Optimize(root,
                {.scored = false, .analyzed_fields = getters.analyzed_fields});
  return root;
}

std::unique_ptr<duckdb::Expression> SplitRowFilter(
  const duckdb::Expression& expr, const duckdb::LogicalGet& get,
  const connector::ScanBindData& bind_data, const SearchGetters& getters,
  duckdb::ClientContext& context,
  std::vector<std::shared_ptr<const irs::Filter>>& leaves) {
  if (ColumnEvaluable(get, bind_data, expr)) {
    return expr.Copy();
  }
  if (auto leaf = BuildIndexLeaf(expr, getters, context)) {
    leaves.push_back(std::move(leaf));
    return std::make_unique<duckdb::BoundReferenceExpression>(
      duckdb::Identifier{expr.ToString()}, duckdb::LogicalType::BOOLEAN,
      leaves.size() - 1);
  }
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONJUNCTION) {
    return nullptr;
  }
  auto split = std::make_unique<duckdb::BoundConjunctionExpression>(
    expr.GetExpressionType());
  for (const auto& child :
       irs::utils::downCast<duckdb::BoundConjunctionExpression>(expr)
         .GetChildren()) {
    auto part =
      SplitRowFilter(*child, get, bind_data, getters, context, leaves);
    if (!part) {
      return nullptr;
    }
    split->GetChildrenMutable().push_back(std::move(part));
  }
  return split;
}

bool TakeRowFilter(const PlannedScan& scan, const SearchGetters& getters,
                   const duckdb::Expression& expr,
                   duckdb::ClientContext& context) {
  const auto& get = scan.Get();
  auto& bind_data = scan.Bind();
  std::vector<std::shared_ptr<const irs::Filter>> leaves;
  auto split = SplitRowFilter(expr, get, bind_data, getters, context, leaves);
  if (!split) {
    return false;
  }
  const auto columns = DistinctColumns(*split);
  if (columns.empty()) {
    return false;
  }
  duckdb::ExpressionIterator::VisitExpressionMutable<
    duckdb::BoundReferenceExpression>(
    split, [&](duckdb::BoundReferenceExpression& ref,
               std::unique_ptr<duckdb::Expression>&) {
      ref.IndexMutable() += columns.size();
    });
  duckdb::ExpressionIterator::VisitExpressionMutable<
    duckdb::BoundColumnRefExpression>(
    split, [&](duckdb::BoundColumnRefExpression& ref,
               std::unique_ptr<duckdb::Expression>& child) {
      const auto index = static_cast<duckdb::idx_t>(
        absl::c_find(columns, ref.Binding()) - columns.begin());
      child = std::make_unique<duckdb::BoundReferenceExpression>(
        ref.GetAlias(), ref.GetReturnType(), index);
    });
  connector::RowFilter row;
  irs::containers::ReserveMore(row.columns, columns.size());
  irs::containers::ReserveMore(row.types, columns.size());
  for (const auto& binding : columns) {
    const auto col_idx =
      get.GetColumnIds()[binding.column_index].GetPrimaryIndex();
    row.columns.push_back(bind_data.columns.ids[col_idx]);
    row.types.push_back(bind_data.columns.types[col_idx]);
  }
  row.leaves = std::move(leaves);
  row.filter = std::make_shared<duckdb::ExpressionFilter>(std::move(split));
  bind_data.search.row_filters.push_back(std::move(row));
  return true;
}

bool TakesColumnConjunct(const PlannedScan& scan,
                         const duckdb::Expression& expr) {
  if (expr.IsVolatile() || expr.CanThrow() || expr.HasParameter() ||
      expr.HasSubquery()) {
    return false;
  }
  if (DistinctColumns(expr).size() != 1 ||
      !ColumnEvaluable(scan.Get(), scan.Bind(), expr)) {
    return true;
  }
  const auto type = expr.GetExpressionType();
  return type == duckdb::ExpressionType::CONJUNCTION_OR ||
         type == duckdb::ExpressionType::COMPARE_IN;
}

void TakeColumnConjuncts(
  PlannedScan& scan, std::vector<std::unique_ptr<duckdb::Expression>>& filters,
  duckdb::ClientContext& context) {
  if (absl::c_none_of(filters, [&](const auto& e) {
        return TakesColumnConjunct(scan, *e);
      })) {
    return;
  }
  WithSearchGetters(scan, context, [&](const SearchGetters& getters) {
    for (size_t i = 0; i < filters.size();) {
      if (TakesColumnConjunct(scan, *filters[i]) &&
          TakeRowFilter(scan, getters, *filters[i], context)) {
        filters.erase(filters.begin() + i);
      } else {
        ++i;
      }
    }
    return true;
  });
}

bool Claimed(const std::unique_ptr<duckdb::Expression>& conjunct,
             const SearchGetters& getters, duckdb::ClientContext& context) {
  irs::BooleanFilter root;
  connector::FilterScorers scorers;
  DeferredClaimBuilder deferred;
  deferred.column_id = &getters.column_id;
  try {
    return TryClaimIResearchConjunctImpl(root, conjunct, getters.getter,
                                         getters.expr_getter, context, &scorers,
                                         &deferred);
  } catch (const irs::SqlError&) {
    return false;
  }
}

}  // namespace

const duckdb::BoundColumnRefExpression* ScoreAnchor(
  const duckdb::BoundFunctionExpression& call) {
  return IsScorerFunctionName(call.Function().GetName().GetIdentifierName())
           ? AnchorOf(call)
           : nullptr;
}

SearchClaims::SearchClaims(duckdb::LogicalOperator& plan,
                           duckdb::ClientContext& context,
                           std::span<const duckdb::ColumnBinding> score_anchors)
  : _index{plan}, _context{context} {
  for (const auto anchor : score_anchors) {
    if (const auto column = _index.Column(anchor)) {
      _scored.insert(column.scan);
    }
  }
}

void SearchClaims::VisitColumn(
  duckdb::ColumnBinding binding, duckdb::idx_t cte_ref,
  absl::FunctionRef<void(const ScanColumn&)> visit) {
  const auto column = _index.Column(binding, cte_ref);
  if (column.computed) {
    VisitColumns(*column.computed, column.cte_ref, visit);
  } else {
    visit(column);
  }
}

void SearchClaims::VisitColumns(
  const duckdb::Expression& expr, duckdb::idx_t cte_ref,
  absl::FunctionRef<void(const ScanColumn&)> visit) {
  duckdb::ExpressionIterator::VisitExpression<duckdb::BoundColumnRefExpression>(
    expr, [&](const duckdb::BoundColumnRefExpression& ref) {
      VisitColumn(ref.Binding(), cte_ref, visit);
    });
}

bool SearchClaims::BindToSource(std::unique_ptr<duckdb::Expression>& expr,
                                duckdb::idx_t cte_ref, ScanColumn& source) {
  if (expr->GetExpressionClass() != duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    bool bound = true;
    duckdb::ExpressionIterator::EnumerateChildren(
      *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
        bound = bound && BindToSource(child, cte_ref, source);
      });
    return bound;
  }
  auto& ref = irs::utils::downCast<duckdb::BoundColumnRefExpression>(*expr);
  const auto column = _index.Column(ref.Binding(), cte_ref);
  if (column.computed) {
    expr = column.computed->Copy();
    return BindToSource(expr, column.cte_ref, source);
  }
  const bool first = !source && !source.set_operation;
  if ((!column && !column.set_operation) ||
      (!first && !SameSource(source, column))) {
    return false;
  }
  source = column;
  ref.BindingMutable() = column.binding;
  return true;
}

void SearchClaims::BindToScans(std::unique_ptr<duckdb::Expression> expr,
                               duckdb::idx_t cte_ref, BoundCopy bound) {
  ScanColumn source;
  if (!BindToSource(expr, cte_ref, source)) {
    bound(nullptr, nullptr);
    return;
  }
  if (!source.set_operation) {
    bound(source.scan, std::move(expr));
    return;
  }
  for (const auto& branch : source.set_operation->children) {
    const auto bindings = branch->GetColumnBindings();
    auto copy = expr->Copy();
    duckdb::ExpressionIterator::VisitExpressionMutable<
      duckdb::BoundColumnRefExpression>(
      copy, [&](duckdb::BoundColumnRefExpression& ref,
                std::unique_ptr<duckdb::Expression>&) {
        ref.BindingMutable() = bindings[ref.Binding().column_index.GetIndex()];
      });
    BindToScans(std::move(copy), source.cte_ref, bound);
  }
}

bool SearchClaims::Scored(const ScanColumn& column) {
  if (!column.set_operation) {
    return _scored.contains(column.scan);
  }
  const auto index = column.binding.column_index.GetIndex();
  return absl::c_any_of(
    column.set_operation->children, [&](const auto& branch) {
      bool scored = true;
      VisitColumn(branch->GetColumnBindings()[index], column.cte_ref,
                  [&](const ScanColumn& in_branch) {
                    scored = scored && Scored(in_branch);
                  });
      return scored;
    });
}

bool SearchClaims::Scored(const duckdb::Expression& predicate) {
  if (_scored.empty()) {
    return false;
  }
  bool scored = true;
  VisitColumns(
    predicate, duckdb::DConstants::INVALID_INDEX,
    [&](const ScanColumn& column) { scored = scored && Scored(column); });
  return scored;
}

void SearchClaims::Ask(duckdb::Expression& conjunct,
                       std::vector<GuardMark> marks) {
  _asked.push_back({.conjunct = &conjunct, .marks = std::move(marks)});
}

void SearchClaims::ClaimEach(
  std::vector<std::unique_ptr<duckdb::Expression>> copies,
  absl::FunctionRef<void(size_t)> claimed) {
  struct Claims {
    std::vector<std::unique_ptr<duckdb::Expression>> copies;
    std::vector<size_t> ids;
  };
  irs::containers::FlatHashMap<PlannedScan*, Claims> claims_by_scan;
  std::vector<size_t> unanswered(copies.size());
  for (size_t id = 0; id != copies.size(); ++id) {
    BindToScans(
      std::move(copies[id]), duckdb::DConstants::INVALID_INDEX,
      [&](PlannedScan* scan, std::unique_ptr<duckdb::Expression> copy) {
        ++unanswered[id];
        if (scan) {
          auto& claims = claims_by_scan[scan];
          claims.copies.push_back(std::move(copy));
          claims.ids.push_back(id);
        }
      });
  }
  for (auto& [scan, claims] : claims_by_scan) {
    duckdb::Optimizer::OptimizeExpressions(_context, claims.copies);
    WithSearchGetters(*scan, _context, [&](const SearchGetters& getters) {
      for (size_t i = 0; i < claims.copies.size(); ++i) {
        const auto id = claims.ids[i];
        if (Claimed(claims.copies[i], getters, _context) &&
            --unanswered[id] == 0) {
          claimed(id);
        }
      }
      return true;
    });
  }
}

bool SearchClaims::OneScoredScan(const duckdb::Expression& conjunct) {
  ScanColumn source;
  bool one = true;
  VisitColumns(conjunct, duckdb::DConstants::INVALID_INDEX,
               [&](const ScanColumn& column) {
                 one = one && _scored.contains(column.scan) &&
                       (!source || SameSource(source, column));
                 source = column;
               });
  return one && !duckdb::ExpressionIterator::AnyExpression<
                  duckdb::BoundOperatorExpression>(
                  conjunct, [](const duckdb::BoundOperatorExpression& op) {
                    return op.GetExpressionType() ==
                           duckdb::ExpressionType::OPERATOR_NOT;
                  });
}

void SearchClaims::MarkAnswered() {
  std::vector<std::unique_ptr<duckdb::Expression>> copies;
  duckdb::expression_map_t<size_t> claims;
  for (auto& asked : _asked) {
    for (auto& mark : asked.marks) {
      if (!mark.in_place) {
        continue;
      }
      const auto [claim, inserted] =
        claims.try_emplace(duckdb::ExpressionKey(*mark.node), copies.size());
      mark.claim = claim->second;
      if (inserted) {
        auto copy = mark.node->Copy();
        copy->SetRewriteGuard(duckdb::RewriteGuard::SCORED);
        copies.push_back(std::move(copy));
      }
    }
  }
  std::vector<bool> answered(copies.size());
  ClaimEach(std::move(copies), [&](size_t id) { answered[id] = true; });
  const auto guards = [&](const GuardMark& mark) {
    return !mark.in_place || answered[mark.claim];
  };
  std::vector<std::unique_ptr<duckdb::Expression>> guarded;
  std::vector<Asked*> simulated;
  std::vector<duckdb::RewriteGuard> kept;
  for (auto& asked : _asked) {
    asked.whole =
      OneScoredScan(*asked.conjunct) && absl::c_all_of(asked.marks, guards);
    if (asked.whole) {
      continue;
    }
    simulated.push_back(&asked);
    kept.clear();
    irs::containers::ReserveMore(kept, asked.marks.size());
    for (const auto& mark : asked.marks) {
      kept.push_back(mark.node->GetRewriteGuard());
      if (guards(mark)) {
        mark.node->SetRewriteGuard(mark.guard);
      }
    }
    guarded.push_back(asked.conjunct->Copy());
    for (size_t i = 0; i != asked.marks.size(); ++i) {
      asked.marks[i].node->SetRewriteGuard(kept[i]);
    }
  }
  duckdb::Optimizer::OptimizeExpressions(_context, guarded);
  std::vector<Asked*> owners;
  copies.clear();
  for (size_t id = 0; id != guarded.size(); ++id) {
    std::vector<std::unique_ptr<duckdb::Expression>> parts;
    parts.push_back(std::move(guarded[id]));
    duckdb::LogicalFilter::SplitPredicates(parts);
    for (auto& part : parts) {
      if (part->IsScored()) {
        copies.push_back(std::move(part));
        owners.push_back(simulated[id]);
        ++simulated[id]->guarded_parts;
      }
    }
  }
  ClaimEach(std::move(copies), [&](size_t id) { ++owners[id]->claimed_parts; });
  for (auto* asked : simulated) {
    asked->whole =
      asked->guarded_parts != 0 && asked->claimed_parts == asked->guarded_parts;
  }
  for (const auto& asked : _asked) {
    if (!asked.whole) {
      continue;
    }
    for (const auto& mark : asked.marks) {
      if (guards(mark)) {
        mark.node->SetRewriteGuard(mark.guard);
      }
    }
  }
}

bool TryClaimSearchFilter(
  std::vector<std::unique_ptr<duckdb::Expression>>& filters, PlannedScan& scan,
  duckdb::ClientContext& context, bool keep_column_forms) {
  return WithSearchGetters(scan, context, [&](const SearchGetters& getters) {
    return ClaimSearchConjuncts(filters, scan.Bind(), getters, context,
                                keep_column_forms);
  });
}

namespace {

void ReplaceProjected(std::unique_ptr<duckdb::Expression>& expr,
                      const duckdb::LogicalProjection& projection) {
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    const auto& binding =
      irs::utils::downCast<duckdb::BoundColumnRefExpression>(*expr).Binding();
    SDB_ASSERT(binding.table_index == projection.table_index);
    expr = projection.expressions[binding.column_index]->Copy();
    return;
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
      ReplaceProjected(child, projection);
    });
}

bool TakeKnownDistance(std::unique_ptr<duckdb::Expression>& expr,
                       const duckdb::Expression& distance,
                       const duckdb::Expression& known) {
  if (expr->Equals(distance)) {
    auto taken = std::make_unique<duckdb::BoundOperatorExpression>(
      duckdb::ExpressionType::OPERATOR_COALESCE, distance.GetReturnType());
    taken->SetAlias(expr->GetAlias());
    taken->GetChildrenMutable().push_back(known.Copy());
    taken->GetChildrenMutable().push_back(std::move(expr));
    expr = std::move(taken);
    return true;
  }
  bool has_taken = false;
  duckdb::ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
      has_taken |= TakeKnownDistance(child, distance, known);
    });
  return has_taken;
}

bool MayKeepNearest(duckdb::LogicalGet& get,
                    const connector::ScanBindData& bind) {
  return !bind.search.nearest && !bind.score.text && !bind.score.vector &&
         !bind.ts_dict.Active() && !bind.offsets.Active() &&
         !bind.partitions_to_scan && !get.extra_info.sample_options &&
         (!get.table_filters.HasFilters() || get.FiltersBeforeLimit());
}

}  // namespace

void ClaimNearest(duckdb::ClientContext& context, duckdb::LogicalTopN& topn) {
  const auto& order = topn.orders[0];
  if (order.type != duckdb::OrderType::ASCENDING ||
      order.null_order != duckdb::OrderByNullType::NULLS_LAST ||
      topn.limit == 0) {
    return;
  }
  auto distance = order.expression->Copy();
  duckdb::LogicalOperator* above = &topn;
  auto* op = topn.children[0].get();
  while (op->type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    ReplaceProjected(distance,
                     irs::utils::downCast<duckdb::LogicalProjection>(*op));
    above = op;
    op = op->children[0].get();
  }
  auto* bind = SearchBindOf(*op);
  if (!bind) {
    return;
  }
  auto& get = irs::utils::downCast<duckdb::LogicalGet>(*op);
  if (!MayKeepNearest(get, *bind)) {
    return;
  }
  PlannedScan scan{get};
  WithSearchGetters(scan, context, [&](const SearchGetters& getters) {
    bind->search.nearest =
      connector::MakeNearest(*distance, topn.limit + topn.offset,
                             /*keeps_ties=*/topn.orders.size() != 1,
                             getters.getter, context, getters.expr_getter);
    return bind->search.nearest != nullptr;
  });
  if (!bind->search.nearest) {
    return;
  }
  if (above == &topn && !topn.HasProjectionMap()) {
    for (duckdb::idx_t column = 0; column != get.GetColumnBindings().size();
         ++column) {
      topn.projection_map.emplace_back(column);
    }
  }
  const duckdb::BoundColumnRefExpression known{
    duckdb::Identifier{connector::kDistanceName},
    duckdb::LogicalType::DOUBLE,
    {get.table_index,
     duckdb::ProjectionIndex{scan.Ensure(connector::kInvertedIndexDistanceId,
                                         duckdb::LogicalType::DOUBLE,
                                         connector::kDistanceName)}}};
  duckdb::LogicalOperatorVisitor::EnumerateExpressions(
    *above, [&](std::unique_ptr<duckdb::Expression>* expr) {
      TakeKnownDistance(*expr, *distance, known);
    });
}

void IResearchPushdownComplexFilter(
  duckdb::ClientContext& context, duckdb::LogicalGet& get,
  duckdb::FunctionData* bind_data_ptr,
  std::vector<std::unique_ptr<duckdb::Expression>>& filters) {
  if (filters.empty()) {
    return;
  }
  auto& bind_data =
    irs::utils::downCast<connector::ScanBindData>(*bind_data_ptr);
  SDB_ASSERT(&bind_data == get.bind_data.get());
  if (!bind_data.score.text) {
    for (auto& filter : filters) {
      if (filter->GetRewriteGuard() == duckdb::RewriteGuard::DERIVED) {
        filter->SetRewriteGuard(duckdb::RewriteGuard::NONE);
      }
    }
  }
  PlannedScan scan{get};
  if (bind_data.ts_dict.Active()) {
    ClaimTsDictFilter(filters, scan, context);
    return;
  }
  if (!bind_data.search.filter) {
    TryClaimAnnRange(filters, scan, context);
    if (!filters.empty()) {
      TryClaimSearchFilter(
        filters, scan, context,
        bind_data.KeepsColumnForms() || bind_data.ReadsRowsOnlySegments());
    }
    if (bind_data.score.vector) {
      TakeColumnConjuncts(scan, filters, context);
    }
  }
  if (absl::c_any_of(filters,
                     [](const auto& e) { return e->HasParameter(); })) {
    bind_data.plan_cache.declined_parameter = true;
  }
}

namespace {

duckdb::Value ShapeValue(const duckdb::LogicalType& type) {
  if (type.IsNumeric()) {
    return duckdb::Value::Numeric(type, 1);
  }
  switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN:
      return duckdb::Value::BOOLEAN(true);
    case duckdb::LogicalTypeId::VARCHAR:
      return duckdb::Value("a");
    case duckdb::LogicalTypeId::UUID:
      return duckdb::Value::UUID(duckdb::hugeint_t{1});
    case duckdb::LogicalTypeId::ENUM:
      if (duckdb::EnumType::GetSize(type) != 0) {
        return duckdb::Value::ENUM(0, type);
      }
      break;
    default:
      break;
  }
  for (const char* text : {"2000-01-01 00:00:00", "1"}) {
    if (auto out = duckdb::Value{text}.DefaultTryCastAs(type);
        out && !out->IsNull()) {
      return *out;
    }
  }
  return duckdb::Value{type};
}

bool IsPlainInteger(const duckdb::LogicalType& type) {
  return type.IsIntegral() && !duckdb::LogicalType::Is128Bit(type.id());
}

const duckdb::BoundColumnRefExpression* CastOfIntegerColumn(
  const duckdb::Expression& expr) {
  if (!duckdb::BoundCastExpression::IsCast(expr)) {
    return nullptr;
  }
  const auto& child = duckdb::BoundCastExpression::Child(
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expr));
  if (child.GetExpressionClass() != duckdb::ExpressionClass::BOUND_COLUMN_REF ||
      !IsPlainInteger(child.GetReturnType()) ||
      !IsPlainInteger(expr.GetReturnType())) {
    return nullptr;
  }
  return &irs::utils::downCast<duckdb::BoundColumnRefExpression>(child);
}

std::unique_ptr<duckdb::Expression> CompareIntegerColumn(
  const duckdb::BoundColumnRefExpression& col, duckdb::ExpressionType op,
  const duckdb::Value& value) {
  using duckdb::ExpressionType;
  const auto& type = col.GetReturnType();
  const auto compare = [&](ExpressionType with, duckdb::Value constant) {
    return duckdb::BoundComparisonExpression::Create(
      with, col.Copy(),
      std::make_unique<duckdb::BoundConstantExpression>(std::move(constant)));
  };
  if (value.IsNull()) {
    return compare(op, duckdb::Value{type});
  }
  if (auto fitted = value.DefaultTryCastAs(type); fitted && !fitted->IsNull()) {
    return compare(op, std::move(*fitted));
  }
  const bool above = value.GetValue<duckdb::hugeint_t>() > 0;
  const bool all = [&] {
    switch (op) {
      case ExpressionType::COMPARE_NOTEQUAL:
        return true;
      case ExpressionType::COMPARE_LESSTHAN:
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        return above;
      case ExpressionType::COMPARE_GREATERTHAN:
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return !above;
      default:
        return false;
    }
  }();
  if (all) {
    return compare(ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                   duckdb::Value::MinimumValue(type));
  }
  return compare(ExpressionType::COMPARE_EQUAL, duckdb::Value{type});
}

std::unique_ptr<duckdb::Expression> FoldColumnCast(
  std::unique_ptr<duckdb::Expression> expr) {
  using duckdb::ExpressionType;
  if (duckdb::BoundComparisonExpression::IsComparison(*expr)) {
    const auto& cmp =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*expr);
    if (!duckdb::IsPlainComparison(cmp.GetExpressionType())) {
      return expr;
    }
    const auto [left, right, type] =
      duckdb::BoundComparisonExpression::ConstantOnTheRight(cmp);
    const auto* col = CastOfIntegerColumn(left);
    const auto* value = duckdb::BoundConstantExpression::TryGetNotNull(right);
    if (!col || !value || !IsPlainInteger(value->type())) {
      return expr;
    }
    return CompareIntegerColumn(*col, type, *value);
  }
  if (expr->GetExpressionType() == ExpressionType::COMPARE_BETWEEN &&
      expr->GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    auto& between =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*expr);
    const auto* col =
      CastOfIntegerColumn(duckdb::BoundBetweenExpression::Input(between));
    const auto* lo = duckdb::BoundConstantExpression::TryGet(
      duckdb::BoundBetweenExpression::LowerBound(between));
    const auto* hi = duckdb::BoundConstantExpression::TryGet(
      duckdb::BoundBetweenExpression::UpperBound(between));
    if (!col || !lo || !hi || (!lo->IsNull() && !IsPlainInteger(lo->type())) ||
        (!hi->IsNull() && !IsPlainInteger(hi->type()))) {
      return expr;
    }
    const auto& type = col->GetReturnType();
    auto lo_fitted = lo->DefaultTryCastAs(type);
    auto hi_fitted = hi->DefaultTryCastAs(type);
    if (lo_fitted && hi_fitted && !lo_fitted->IsNull() &&
        !hi_fitted->IsNull()) {
      return duckdb::BoundBetweenExpression::Create(
        col->Copy(),
        std::make_unique<duckdb::BoundConstantExpression>(
          std::move(*lo_fitted)),
        std::make_unique<duckdb::BoundConstantExpression>(
          std::move(*hi_fitted)),
        duckdb::BoundBetweenExpression::LowerInclusive(between),
        duckdb::BoundBetweenExpression::UpperInclusive(between));
    }
    return std::make_unique<duckdb::BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_AND,
      CompareIntegerColumn(
        *col, duckdb::BoundBetweenExpression::LowerComparisonType(between),
        *lo),
      CompareIntegerColumn(
        *col, duckdb::BoundBetweenExpression::UpperComparisonType(between),
        *hi));
  }
  return expr;
}

void MinMatchRows(duckdb::DataChunk& args, duckdb::ExpressionState&,
                  duckdb::Vector& result) {
  const auto count = args.size();
  const auto needed = args.data[0].Values<uint32_t>()[0].GetValue();
  struct Tally {
    uint32_t matched;
    uint32_t unknown;
  };
  std::array<Tally, STANDARD_VECTOR_SIZE> tallies;
  std::fill_n(tallies.begin(), count, Tally{});
  for (duckdb::idx_t i = 1; i < args.ColumnCount(); ++i) {
    for (const auto branch : args.data[i].Values<bool>()) {
      auto& tally = tallies[branch.GetIndex()];
      if (!branch.IsValid()) {
        ++tally.unknown;
      } else if (branch.GetValue()) {
        ++tally.matched;
      }
    }
  }
  auto writer = duckdb::FlatVector::Writer<bool>(result, count);
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto& tally = tallies[row];
    if (tally.matched >= needed) {
      writer.WriteValue(true);
    } else if (tally.matched + tally.unknown < needed) {
      writer.WriteValue(false);
    } else {
      writer.WriteNull();
    }
  }
}

std::unique_ptr<duckdb::Expression> MinMatchRowsOf(
  uint32_t needed, std::vector<std::unique_ptr<duckdb::Expression>> branches) {
  duckdb::ScalarFunction fn(duckdb::Identifier{"sdb_min_match"},
                            {duckdb::LogicalType::UINTEGER},
                            duckdb::LogicalType::BOOLEAN, MinMatchRows, nullptr,
                            nullptr, nullptr, duckdb::LogicalType::BOOLEAN);
  fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  std::vector<std::unique_ptr<duckdb::Expression>> children;
  children.reserve(branches.size() + 1);
  children.push_back(std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value::UINTEGER(needed)));
  children.append_range(std::views::as_rvalue(branches));
  return std::make_unique<duckdb::BoundFunctionExpression>(
    duckdb::BoundScalarFunction(fn), std::move(children), nullptr);
}

using RowColumns =
  irs::containers::FlatHashMap<connector::BindingKey, duckdb::idx_t>;

std::unique_ptr<duckdb::Expression> RowValueOf(
  std::unique_ptr<duckdb::Expression> expr, const RowColumns& columns) {
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    const auto& ref =
      irs::utils::downCast<duckdb::BoundColumnRefExpression>(*expr);
    return std::make_unique<duckdb::BoundReferenceExpression>(
      ref.GetAlias(), ref.GetReturnType(),
      columns.at(connector::MakeBindingKey(ref.Binding())));
  }
  if (duckdb::BoundCastExpression::IsCast(*expr)) {
    auto& cast = irs::utils::downCast<duckdb::BoundFunctionExpression>(*expr);
    const auto& target = cast.GetReturnType();
    auto& operand = duckdb::BoundCastExpression::ChildMutable(cast);
    if (irs::pg::IsTsquery(target) ||
        irs::pg::IsTsquery(operand->GetReturnType())) {
      auto value = RowValueOf(std::move(operand), columns);
      SDB_ASSERT(value->GetReturnType().id() == duckdb::LogicalTypeId::BOOLEAN);
      const auto needed = connector::TryGetMinMatchModifier(target);
      if (!needed) {
        SDB_ASSERT(target.id() == duckdb::LogicalTypeId::BOOLEAN ||
                   connector::HasGroupModifier(target));
        return value;
      }
      SDB_ASSERT(value->GetExpressionType() ==
                 duckdb::ExpressionType::CONJUNCTION_OR);
      return MinMatchRowsOf(
        *needed,
        std::move(
          irs::utils::downCast<duckdb::BoundConjunctionExpression>(*value)
            .GetChildrenMutable()));
    }
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
      child = RowValueOf(std::move(child), columns);
    });
  return expr;
}

}  // namespace

std::unique_ptr<duckdb::Expression> NormalizeClaimShape(
  duckdb::ClientContext& context, std::unique_ptr<duckdb::Expression> expr) {
  duckdb::ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
      child = NormalizeClaimShape(context, std::move(child));
    });
  if (expr->GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONSTANT &&
      expr->GetExpressionClass() != duckdb::ExpressionClass::BOUND_LAMBDA &&
      expr->IsFoldable()) {
    duckdb::Value folded;
    if (duckdb::ExpressionExecutor::TryEvaluateFoldable(
          context, *expr, folded, std::numeric_limits<duckdb::idx_t>::max())) {
      return std::make_unique<duckdb::BoundConstantExpression>(
        std::move(folded));
    }
  }
  if (StrictOverNull(*expr)) {
    return std::make_unique<duckdb::BoundConstantExpression>(
      duckdb::Value{expr->GetReturnType()});
  }
  return FoldColumnCast(std::move(expr));
}

std::unique_ptr<duckdb::Expression> SubstituteParameters(
  std::unique_ptr<duckdb::Expression> expr, bool with_values) {
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::BOUND_PARAMETER) {
    const auto& param =
      irs::utils::downCast<duckdb::BoundParameterExpression>(*expr);
    auto value = with_values ? param.ParameterData()->GetValue()
                             : ShapeValue(param.GetReturnType());
    if (!with_values && value.IsNull()) {
      return nullptr;
    }
    if (value.type() != param.GetReturnType()) {
      value = value.DefaultCastAs(param.GetReturnType());
    }
    return std::make_unique<duckdb::BoundConstantExpression>(std::move(value));
  }
  if (!with_values && duckdb::BoundCastExpression::IsCast(*expr)) {
    auto& cast = irs::utils::downCast<duckdb::BoundFunctionExpression>(*expr);
    auto& child = duckdb::BoundCastExpression::ChildMutable(cast);
    if (child->GetExpressionClass() ==
        duckdb::ExpressionClass::BOUND_PARAMETER) {
      if (auto value = ShapeValue(duckdb::BoundCastExpression::TargetType(cast))
                         .DefaultTryCastAs(child->GetReturnType());
          value && !value->IsNull()) {
        child =
          std::make_unique<duckdb::BoundConstantExpression>(std::move(*value));
        return expr;
      }
    }
  }
  bool unshaped = false;
  duckdb::ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
      if (!unshaped) {
        child = SubstituteParameters(std::move(child), with_values);
        unshaped = !child;
      }
    });
  return unshaped ? nullptr : std::move(expr);
}

std::optional<RowForm> RowFormOf(const duckdb::Expression& conjunct) {
  if (conjunct.IsVolatile() || conjunct.HasParameter() ||
      conjunct.HasSubquery() || CallsSearchStub(conjunct)) {
    return std::nullopt;
  }
  RowForm form;
  RowColumns columns;
  duckdb::ExpressionIterator::VisitExpression<duckdb::BoundColumnRefExpression>(
    conjunct, [&](const duckdb::BoundColumnRefExpression& ref) {
      if (columns
            .try_emplace(connector::MakeBindingKey(ref.Binding()),
                         form.columns.size())
            .second) {
        form.columns.push_back(&ref);
      }
    });
  if (form.columns.empty()) {
    return std::nullopt;
  }
  form.expr = RowValueOf(conjunct.Copy(), columns);
  if (form.expr->CanThrow()) {
    return std::nullopt;
  }
  return form;
}

std::unique_ptr<duckdb::Expression> ColumnFormOf(
  std::unique_ptr<duckdb::Expression> conjunct) {
  duckdb::ExpressionIterator::VisitExpressionMutable<
    duckdb::BoundColumnRefExpression>(
    conjunct, [](duckdb::BoundColumnRefExpression& ref,
                 std::unique_ptr<duckdb::Expression>& child) {
      child = std::make_unique<duckdb::BoundReferenceExpression>(
        ref.GetAlias(), ref.GetReturnType(), 0ULL);
    });
  return conjunct;
}

std::optional<connector::SearchColumnInfo> ResolveSearchColumnById(
  const connector::ScanBindData& scan, duckdb::ClientContext& context,
  connector::ColumnId col_id, bool column_stored) {
  auto column_info = ColumnInfoOf(scan, context, col_id);
  if (!column_info) {
    return std::nullopt;
  }
  if (!scan.relation.StoresExpression(col_id) && !scan.IsViewBacked() &&
      scan.IsColumnNotNull(col_id)) {
    column_info->nullable = false;
  }
  column_info->column_stored = column_stored;
  return column_info;
}

}  // namespace sdb::optimizer

void duckdb::RewriteSearchCalls(
  duckdb::OptimizerPassInput& input,
  std::unique_ptr<duckdb::LogicalOperator>& plan) {
  sdb::optimizer::RewriteSearchCallsToColumnRefs(input, plan);
}

void duckdb::FinishSearchScans(duckdb::OptimizerPassInput& input,
                               std::unique_ptr<duckdb::LogicalOperator>& plan) {
  sdb::optimizer::FinishSearchScans(input, plan);
}
