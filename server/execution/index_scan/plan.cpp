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

#include "server/execution/index_scan/plan.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <cmath>

#include "iresearch/runtime/settings.hpp"
#include "iresearch/search/explain/plan.hpp"
#include "iresearch/search/filters/all.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/lazy.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/list.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/names.hpp"
#include "server/execution/index_scan/deferred_check.hpp"
#include "server/execution/index_scan/distance_explanation.hpp"
#include "server/execution/index_scan/offsets_writer.hpp"
#include "server/execution/index_scan/score_explanation.hpp"
#include "server/execution/index_scan/source/factory.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/set.hpp"
#include "server/planner/index/expression.hpp"
#include "server/storage/index_terms.hpp"
#include "server/storage/row_position.hpp"

namespace sdb::connector {
namespace {

std::optional<duckdb::LogicalType> VirtualIndexColumnType(ColumnId col_id) {
  if (col_id == kInvertedIndexScoreId || col_id == kInvertedIndexTermScoreId) {
    return duckdb::LogicalType::FLOAT;
  }
  if (col_id == kInvertedIndexOffsetsId) {
    return MakeOffsetsType();
  }
  if (col_id == kInvertedIndexExplainId) {
    return duckdb::LogicalType::VARIANT();
  }
  if (col_id == kInvertedIndexTermId) {
    return duckdb::LogicalType::VARCHAR;
  }
  if (col_id == kInvertedIndexTermRawId) {
    return duckdb::LogicalType::BLOB;
  }
  if (col_id == kInvertedIndexTermCountId) {
    return duckdb::LogicalType::INTEGER;
  }
  if (col_id == kInvertedIndexTermFreqId) {
    return duckdb::LogicalType::BIGINT;
  }
  return std::nullopt;
}

std::unique_ptr<duckdb::TableFilter> MakeNotNullFilter(
  const duckdb::LogicalType& type) {
  return std::make_unique<duckdb::ExpressionFilter>(
    duckdb::ExpressionFilter::CreateNullCheckExpression(
      std::make_unique<duckdb::BoundReferenceExpression>(type, 0ULL),
      duckdb::ExpressionType::OPERATOR_IS_NOT_NULL));
}

std::unique_ptr<duckdb::Expression> EvaluateDynamicFilters(
  const duckdb::Expression& expr) {
  if (expr.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_AND) {
    auto result = std::make_unique<duckdb::BoundConjunctionExpression>(
      duckdb::ExpressionType::CONJUNCTION_AND);
    for (const auto& child :
         irs::utils::downCast<duckdb::BoundConjunctionExpression>(expr)
           .GetChildren()) {
      result->GetChildrenMutable().push_back(EvaluateDynamicFilters(*child));
    }
    return result;
  }
  if (!duckdb::ExpressionFilter::GetOptionalDynamicFilterData(expr)) {
    return expr.Copy();
  }
  const auto child = duckdb::ExpressionFilter::GetOptionalFilterChild(expr);
  float threshold = 0;
  duckdb::idx_t vectors_to_check = 0;
  duckdb::GetThresholdAndVectorsToCheck(
    duckdb::SelectivityOptionalFilterType::MIN_MAX, threshold,
    vectors_to_check);
  return duckdb::CreateSelectivityOptionalFilterExpression(
    child->Copy(),
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expr)
      .GetChildren()[0]
      ->GetReturnType(),
    threshold, vectors_to_check);
}

irs::NullCheckKind DetectNullCheck(const duckdb::Expression& expr) {
  const auto type = expr.GetExpressionType();
  if ((type != duckdb::ExpressionType::OPERATOR_IS_NULL &&
       type != duckdb::ExpressionType::OPERATOR_IS_NOT_NULL) ||
      expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_OPERATOR) {
    return irs::NullCheckKind::None;
  }
  const auto& children =
    irs::utils::downCast<duckdb::BoundOperatorExpression>(expr).GetChildren();
  if (children.size() != 1) {
    return irs::NullCheckKind::None;
  }
  const auto* ref = children.front().get();
  while (duckdb::BoundCastExpression::IsCast(*ref)) {
    const auto& child = duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*ref));
    if (duckdb::BoundCastExpression::CastCanThrow(
          child.GetReturnType(), ref->GetReturnType(), false)) {
      return irs::NullCheckKind::None;
    }
    ref = &child;
  }
  if (ref->GetExpressionClass() != duckdb::ExpressionClass::BOUND_REF) {
    return irs::NullCheckKind::None;
  }
  return type == duckdb::ExpressionType::OPERATOR_IS_NULL
           ? irs::NullCheckKind::IsNull
           : irs::NullCheckKind::IsNotNull;
}

template<ScoreEmit E>
void EmitScoreFilterExec(duckdb::DataChunk& args, duckdb::ExpressionState&,
                         duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<float, float>(
    args.data[0], result, args.size(),
    [](float score) { return ApplyScoreEmit(E, score); });
}

std::unique_ptr<duckdb::Expression> WrapScoreEmit(
  std::unique_ptr<duckdb::Expression> score_ref, ScoreEmit emit) {
  duckdb::scalar_function_t exec;
  switch (emit) {
    case ScoreEmit::SqrtNeg:
      exec = EmitScoreFilterExec<ScoreEmit::SqrtNeg>;
      break;
    case ScoreEmit::OneMinus:
      exec = EmitScoreFilterExec<ScoreEmit::OneMinus>;
      break;
    case ScoreEmit::Negate:
      exec = EmitScoreFilterExec<ScoreEmit::Negate>;
      break;
    case ScoreEmit::ZeroMinus:
      exec = EmitScoreFilterExec<ScoreEmit::ZeroMinus>;
      break;
    case ScoreEmit::Identity:
      return score_ref;
  }
  duckdb::ScalarFunction fn(duckdb::Identifier{"sdb_score_emit"},
                            {duckdb::LogicalType::FLOAT},
                            duckdb::LogicalType::FLOAT, std::move(exec));
  std::vector<std::unique_ptr<duckdb::Expression>> children;
  children.push_back(std::move(score_ref));
  return std::make_unique<duckdb::BoundFunctionExpression>(
    duckdb::BoundScalarFunction(fn), std::move(children), nullptr);
}

void WrapScoreRefsWithEmit(std::unique_ptr<duckdb::Expression>& expr,
                           ScoreEmit emit) {
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::BOUND_REF) {
    expr = WrapScoreEmit(std::move(expr), emit);
    return;
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<duckdb::Expression>& child) {
      WrapScoreRefsWithEmit(child, emit);
    });
}

bool HoldsRuntimeFilter(const duckdb::Expression& expr) {
  return (expr.GetExpressionClass() ==
            duckdb::ExpressionClass::BOUND_FUNCTION &&
          duckdb::TableFilterFunctions::IsTableFilterFunction(
            irs::utils::downCast<duckdb::BoundFunctionExpression>(expr)
              .Function())) ||
         duckdb::ExpressionIterator::AnyChild(expr, HoldsRuntimeFilter);
}

uint64_t BytesOf(const duckdb::Value& value) {
  uint64_t bytes = sizeof(value);
  if (value.IsNull()) {
    return bytes;
  }
  const auto type = value.type().InternalType();
  if (type == duckdb::PhysicalType::VARCHAR) {
    bytes += duckdb::StringValue::Get(value).size();
  } else if (value.type().IsNested()) {
    for (const auto& child : type == duckdb::PhysicalType::STRUCT
                               ? duckdb::StructValue::GetChildren(value)
                               : duckdb::ListOrArrayChildren(value)) {
      bytes += BytesOf(child);
    }
  }
  return bytes;
}

uint64_t BytesOf(const duckdb::Expression& expr) {
  uint64_t bytes = sizeof(duckdb::BoundFunctionExpression);
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONSTANT) {
    bytes += BytesOf(
      irs::utils::downCast<duckdb::BoundConstantExpression>(expr).GetValue());
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) { bytes += BytesOf(child); });
  return bytes;
}

class LastingExpression final : public irs::LastingFilter {
 public:
  explicit LastingExpression(const duckdb::Expression& expr)
    : LastingFilter{expr.Hash()}, _expr{&expr} {}
  explicit LastingExpression(std::unique_ptr<duckdb::Expression> expr)
    : LastingFilter{expr->Hash()}, _expr{expr.get()}, _owned{std::move(expr)} {}

  bool Equals(const irs::LastingFilter& other) const final {
    return _expr->Equals(*irs::utils::downCast<LastingExpression>(other)._expr);
  }

  std::shared_ptr<const irs::LastingFilter> Share() const final {
    return _shared.Get(
      [&] { return std::make_shared<LastingExpression>(_expr->Copy()); });
  }

  uint64_t Bytes() const final { return BytesOf(*_expr); }

 private:
  const duckdb::Expression* _expr;
  std::unique_ptr<duckdb::Expression> _owned;
  irs::Lazy<std::shared_ptr<const irs::LastingFilter>> _shared;
};

std::unique_ptr<const irs::LastingFilter> ToLastingFilter(
  const duckdb::Expression& expr) {
  if (!expr.IsConsistent() || expr.HasParameter() || HoldsRuntimeFilter(expr) ||
      !ComputedFromRowAlone(expr)) {
    return nullptr;
  }
  return std::make_unique<LastingExpression>(expr);
}

void BindExpressionFilter(ScanGlobalState::ColFilter& cf,
                          const duckdb::TableFilter& filter,
                          duckdb::LogicalType type) {
  const auto& expr = *duckdb::ExpressionFilter::GetExpressionFilter(
                        filter, "BindExpressionFilter")
                        .expr;
  cf.filter = &filter;
  cf.type = std::move(type);
  cf.null_check = DetectNullCheck(expr);
  cf.not_null = MakeNotNullFilter(cf.type);
  cf.split = cf.extract_path.empty() ? irs::ScanFilter::Of(expr) : std::nullopt;
}

void BuildTableFilter(ScanGlobalState& state, const ScanBindData& bind_data,
                      const duckdb::TableFilterSet& filters) {
  const auto score_emit = bind_data.score.vector
                            ? bind_data.score.vector->score_emit
                            : ScoreEmit::Identity;
  const auto push_score_filter = [&](const duckdb::TableFilter& filter) {
    const duckdb::TableFilter* pushed = &filter;
    if (score_emit != ScoreEmit::Identity) {
      auto adjusted = duckdb::ExpressionFilter::GetExpressionFilter(
                        filter, "BuildTableFilter")
                        .expr->Copy();
      WrapScoreRefsWithEmit(adjusted, score_emit);
      auto owned =
        std::make_unique<duckdb::ExpressionFilter>(std::move(adjusted));
      pushed = owned.get();
      state.emit_score_filters.push_back(std::move(owned));
    }
    state.col_filters.push_back(
      {.field = 0, .filter = pushed, .is_score = true});
    if (auto dyn =
          duckdb::ExpressionFilter::GetOptionalDynamicFilterData(*pushed)) {
      state.score_dynamic_filter = std::move(dyn);
    }
  };
  const bool remembers =
    duckdb::Settings::Get<"sdb_filter_cache", bool>(*state.client_context);
  for (const auto& entry : filters) {
    const duckdb::idx_t proj_idx = entry.GetIndex();
    if (proj_idx == state.score_output_idx) {
      push_score_filter(entry.Filter());
      continue;
    }
    const auto bind_index = state.projected_columns[proj_idx];
    if (bind_index == duckdb::DConstants::INVALID_INDEX) {
      continue;
    }
    const auto col_id = bind_data.columns.ids[bind_index];
    if (col_id == kInvertedIndexScoreId) {
      push_score_filter(entry.Filter());
      continue;
    }
    if (!bind_data.relation.Stores(col_id)) {
      state.has_lookup_filter = true;
    } else {
      auto& cf = state.col_filters.emplace_back();
      cf.field = col_id;
      const auto& expr = *duckdb::ExpressionFilter::GetExpressionFilter(
                            entry.Filter(), "BuildTableFilter")
                            .expr;
      cf.is_dynamic = duckdb::ExpressionFilter::ContainsInternalFunction(
        expr, duckdb::DynamicFilterScalarFun::NAME);
      cf.optional =
        duckdb::ExpressionFilter::IsRootNonSelectivityOptionalFilter(
          entry.Filter());
      auto type = bind_data.columns.types[bind_index];
      if (proj_idx < state.projected_column_indexes.size()) {
        const auto& column_index = state.projected_column_indexes[proj_idx];
        if (column_index.IsPushdownExtract() && column_index.HasChildren()) {
          DecodeExtractPath(column_index, type, cf.extract_path);
          type = column_index.GetScanType();
        }
      }
      BindExpressionFilter(cf, entry.Filter(), std::move(type));
      if (duckdb::ExpressionFilter::GetOptionalDynamicFilterData(expr)) {
        const auto& per_row = state.dynamic_filters.emplace_back(
          std::make_unique<duckdb::ExpressionFilter>(
            EvaluateDynamicFilters(expr),
            duckdb::ExpressionFilter::GetExpressionFilter(entry.Filter(),
                                                          "BuildTableFilter")
              .column_indexes));
        cf.filter = per_row.get();
      }
      if (remembers) {
        cf.lasting = ToLastingFilter(expr);
      }
    }
  }
}

void BuildRowFilters(ScanGlobalState& state, const ScanBindData& bind_data) {
  for (const auto& row : bind_data.search.row_filters) {
    auto& cf = state.col_filters.emplace_back();
    if (row.columns.size() == 1 && row.leaves.empty()) {
      cf.field = row.columns.front();
      BindExpressionFilter(cf, *row.filter, row.types.front());
      continue;
    }
    cf.filter = row.filter.get();
    cf.row_fields.assign(row.columns.begin(), row.columns.end());
    cf.row_types = row.types;
    cf.row_types.resize(row.types.size() + row.leaves.size(),
                        duckdb::LogicalType::BOOLEAN);
    cf.row_leaves = row.leaves;
    cf.field = cf.row_fields.front();
    cf.type = cf.row_types.front();
  }
}

void AddDualFilter(ScanGlobalState& state, std::span<const ColumnId> columns,
                   std::span<const duckdb::LogicalType> types,
                   const duckdb::TableFilter& filter) {
  auto& cf = state.dual_filters.emplace_back();
  if (columns.size() == 1) {
    cf.field = columns.front();
    BindExpressionFilter(cf, filter, types.front());
    return;
  }
  cf.filter = &filter;
  cf.row_fields.assign(columns.begin(), columns.end());
  cf.row_types.assign(types.begin(), types.end());
  cf.field = cf.row_fields.front();
  cf.type = cf.row_types.front();
}

void BuildDualFilters(ScanGlobalState& state,
                      std::span<const RowFilter> duals) {
  for (const auto& dual : duals) {
    AddDualFilter(state, dual.columns, dual.types, *dual.filter);
  }
}

std::optional<ColumnId> FetchableColumn(
  const ScanBindData& bind, const duckdb::ColumnIndex& column_index) {
  const auto bind_col = column_index.GetPrimaryIndex();
  if (column_index.IsVirtualColumn() || column_index.HasChildren() ||
      bind_col >= bind.columns.ids.size()) {
    return std::nullopt;
  }
  const auto col_id = bind.columns.ids[bind_col];
  if (VirtualIndexColumnType(col_id)) {
    return std::nullopt;
  }
  return col_id;
}

void ApplyDeferredClaim(ScanGlobalState& state, DeferredBuild&& built) {
  state.owned_where = std::move(built.filter);
  state.owned_index_only = std::move(built.index_only);
  state.owned_where_scorers = std::move(built.scorers);
  for (auto& dual : built.dual_filters) {
    const auto& owned =
      state.deferred_filters.emplace_back(std::move(dual.filter));
    AddDualFilter(state, dual.columns, dual.types, *owned);
  }
  state.deferred_checks = std::move(built.checks);
  AddDeferredChecks(state, state.deferred_checks);
}

void NullMissingDistances(duckdb::Vector& distances, duckdb::idx_t count) {
  const auto* data = duckdb::FlatVector::GetData<float>(distances);
  bool owned = false;
  for (duckdb::idx_t i = 0; i != count; ++i) {
    if (!std::isnan(data[i])) {
      continue;
    }
    auto& validity = duckdb::FlatVector::ValidityMutable(distances);
    if (!owned) {
      validity.Initialize(count);
      owned = true;
    }
    validity.SetInvalid(i);
  }
}

template<typename RowOf>
void FillPlaces(const search::StoreVersion& version, uint32_t seg,
                duckdb::idx_t count, duckdb::Vector& out, RowOf&& row_of) {
  duckdb::FlatVector::SetSize(out, count);
  auto* places = duckdb::FlatVector::GetDataMutable<duckdb::row_t>(out);
  search::RowPlaces place{version};
  for (duckdb::idx_t i = 0; i != count; ++i) {
    places[i] =
      static_cast<duckdb::row_t>(place.Of(MakeRowPosition(seg, row_of(i))));
  }
}

}  // namespace

const irs::Filter& MatchAllFilter() {
  static const irs::All kInstance;
  return kInstance;
}

bool AnswersFilter(const irs::ScanColumn& output,
                   const duckdb::TableFilter& filter) {
  const auto& expr =
    *duckdb::ExpressionFilter::GetExpressionFilter(filter, "AnswersFilter")
       .expr;
  if (DetectNullCheck(expr) != irs::NullCheckKind::None) {
    return true;
  }
  const auto split = irs::ScanFilter::Of(expr);
  return split && (split->TestsEmptiness() || output.Answers(split->input));
}

float StaticScoreFloor(const duckdb::Expression& expr, bool& exact) {
  static constexpr auto kNone = std::numeric_limits<float>::lowest();
  exact = false;
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONJUNCTION) {
    if (expr.GetExpressionType() != duckdb::ExpressionType::CONJUNCTION_AND) {
      return kNone;
    }
    float floor = kNone;
    bool all_exact = true;
    for (const auto& child :
         irs::utils::downCast<duckdb::BoundConjunctionExpression>(expr)
           .GetChildren()) {
      bool child_exact = false;
      floor = std::max(floor, StaticScoreFloor(*child, child_exact));
      all_exact &= child_exact;
    }
    exact = all_exact;
    return floor;
  }
  if (!duckdb::BoundComparisonExpression::IsComparison(expr)) {
    return kNone;
  }
  const auto& cmp = irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
  const auto* ref = &duckdb::BoundComparisonExpression::Left(cmp);
  const auto* cst = &duckdb::BoundComparisonExpression::Right(cmp);
  auto type = expr.GetExpressionType();
  if (ref->GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONSTANT) {
    std::swap(ref, cst);
    type = duckdb::FlipComparisonExpression(type);
  }
  if (type != duckdb::ExpressionType::COMPARE_GREATERTHAN &&
      type != duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
    return kNone;
  }
  while (duckdb::BoundCastExpression::IsCast(*ref)) {
    const auto& child = duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*ref));
    if (ref->GetReturnType().id() != duckdb::LogicalTypeId::DOUBLE ||
        child.GetReturnType().id() != duckdb::LogicalTypeId::FLOAT) {
      return kNone;
    }
    ref = &child;
  }
  if (ref->GetExpressionClass() != duckdb::ExpressionClass::BOUND_REF ||
      cst->GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONSTANT) {
    return kNone;
  }
  const auto& val =
    irs::utils::downCast<duckdb::BoundConstantExpression>(*cst).GetValue();
  if (val.IsNull() || !val.type().IsNumeric()) {
    return kNone;
  }
  const double c = val.GetValue<double>();
  if (std::isnan(c)) {
    return kNone;
  }
  const bool strict = type == duckdb::ExpressionType::COMPARE_GREATERTHAN;
  float t = static_cast<float>(c);
  if (strict ? static_cast<double>(t) > c : static_cast<double>(t) >= c) {
    t = std::nextafterf(t, kNone);
  }
  exact = true;
  return t;
}

void DecodeExtractPath(const duckdb::ColumnIndex& column_index,
                       const duckdb::LogicalType& root_type,
                       std::vector<std::string_view>& out) {
  SDB_ASSERT(column_index.ChildIndexCount() == 1);
  const duckdb::ColumnIndex* node = &column_index.GetChildIndex(0);
  const duckdb::LogicalType* cur_type = &root_type;
  while (true) {
    if (node->HasPrimaryIndex()) {
      SDB_ASSERT(cur_type->id() == duckdb::LogicalTypeId::STRUCT,
                 "Numeric identifiers are only in structs");
      const auto node_index = node->GetPrimaryIndex();
      const auto& children = duckdb::StructType::GetChildTypes(*cur_type);
      SDB_ASSERT(node_index < children.size(), "Invalid index node");
      out.emplace_back(children[node_index].first.GetIdentifierName());
      cur_type = &children[node_index].second;
    } else {
      out.emplace_back(node->GetFieldName());
    }
    if (!node->HasChildren()) {
      break;
    }
    SDB_ASSERT(node->ChildIndexCount() == 1);
    node = &node->GetChildIndex(0);
  }
}

void AcquireScanSnapshot(ScanGlobalState& state, duckdb::ClientContext& context,
                         const ScanBindData& bind_data) {
  state.view = bind_data.Read(context);
  std::optional<DeferredBuild> built;
  if (bind_data.plan_cache.deferred) {
    built = BuildDeferredFilter(context, bind_data, *state.view.version);
  }
  state.reader = state.view.version->Segments();
  state.total_segments = state.view.version->Segments().size();
  if (built) {
    ApplyDeferredClaim(state, std::move(*built));
  }
}

void InitScanState(ScanGlobalState& state, duckdb::ClientContext* context,
                   const ScanBindData& bind_data,
                   duckdb::TableFunctionInitInput& input) {
  state.in_output.assign(input.column_ids.size(), input.projection_ids.empty());
  for (const auto proj : input.projection_ids) {
    state.in_output[proj] = true;
  }
  const auto num_bind_columns = bind_data.columns.ids.size();
  state.bind_slots.assign(num_bind_columns, duckdb::DConstants::INVALID_INDEX);
  for (auto col_id : input.column_ids) {
    const auto proj = state.projected_columns.size();
    if (col_id == kColumnIdentifierGeneratedPk) {
      auto pk_type = GeneratedPkTypeOf(bind_data);
      if (!pk_type) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("projecting the rowid through an inverted-index scan is not "
                  "supported"));
      }
      state.generated_pk_output_idx = proj;
      state.projected_columns.push_back(duckdb::DConstants::INVALID_INDEX);
      state.projected_types.push_back(std::move(*pk_type));
    } else if (col_id == kColumnIdentifierDocAddress) {
      state.doc_address_output_idx = proj;
      state.projected_columns.push_back(duckdb::DConstants::INVALID_INDEX);
      state.projected_types.push_back(duckdb::LogicalType::BIGINT);
    } else if (col_id == kColumnIdentifierRowId) {
      state.row_id_output_idx = proj;
      state.projected_columns.push_back(duckdb::DConstants::INVALID_INDEX);
      state.projected_types.push_back(duckdb::LogicalType::BIGINT);
    } else if (col_id == kColumnIdentifierTableOid) {
      state.tableoid_output_idx = proj;
      state.tableoid_value = bind_data.relation.oid;
      state.projected_columns.push_back(duckdb::DConstants::INVALID_INDEX);
      state.projected_types.push_back(duckdb::LogicalType::BIGINT);
    } else if (col_id ==
                 duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX ||
               col_id == kColumnIdentifierPkRowNumber) {
      const bool file_index =
        col_id == duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX;
      const auto spec = ViewPkSpecOf(bind_data);
      if (!spec || !IsGlobPK(*spec)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("column \"", file_index ? "file_index" : "row_number",
                  "\" is only served by glob-backed inverted indexes"));
      }
      (file_index ? state.file_index_output_idx : state.row_number_output_idx) =
        proj;
      state.projected_columns.push_back(duckdb::DConstants::INVALID_INDEX);
      state.projected_types.push_back(file_index ? duckdb::LogicalType::UBIGINT
                                                 : duckdb::LogicalType::BIGINT);
    } else if (col_id == duckdb::COLUMN_IDENTIFIER_ROW_NUMBER) {
      state.numbering_output_idx = proj;
      state.projected_columns.push_back(duckdb::DConstants::INVALID_INDEX);
      state.projected_types.push_back(duckdb::LogicalType::BIGINT);
    } else if (col_id == duckdb::COLUMN_IDENTIFIER_EMPTY) {
      state.empty_output_idx = proj;
      state.projected_columns.push_back(duckdb::DConstants::INVALID_INDEX);
      state.projected_types.push_back(duckdb::LogicalType::BOOLEAN);
      continue;
    } else if (col_id == duckdb::COLUMN_IDENTIFIER_ROW_ID &&
               bind_data.relation.IsIndex()) {
      catalog::ThrowCannotOpen(bind_data.relation.name, catalog::Kind::Index);
    } else if (col_id >= duckdb::VIRTUAL_COLUMN_START) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("projecting virtual column ", col_id,
                " through an inverted-index scan is not supported"));
    } else if (col_id < num_bind_columns) {
      state.bind_slots[col_id] = proj;
      const auto catalog_col_id = bind_data.columns.ids[col_id];
      if (const auto virtual_type = VirtualIndexColumnType(catalog_col_id)) {
        if (catalog_col_id == kInvertedIndexScoreId) {
          state.score_output_idx = proj;
        } else if (catalog_col_id == kInvertedIndexExplainId) {
          state.explain_output_idx = proj;
        }
        state.projected_columns.push_back(duckdb::DConstants::INVALID_INDEX);
        state.projected_types.push_back(*virtual_type);
      } else {
        state.projected_columns.push_back(col_id);
        const auto& col_index = input.column_indexes[proj];
        if (col_index.IsPushdownExtract() && col_index.HasChildren()) {
          state.projected_types.push_back(col_index.GetScanType());
        } else {
          state.projected_types.push_back(bind_data.columns.Output(col_id).Type(
            bind_data.columns.types[col_id]));
        }
      }
    } else {
      continue;
    }
    if (state.in_output[proj]) {
      state.has_output_column = true;
    }
  }

  state.lookup_projected_columns = state.projected_columns;
  state.has_real_column = absl::c_any_of(state.projected_columns, [](auto p) {
    return p != duckdb::DConstants::INVALID_INDEX;
  });

  state.client_context = context;
  state.projected_column_indexes = input.column_indexes;
  SDB_ASSERT(state.projected_column_indexes.size() ==
             state.projected_columns.size());

  if (!input.projection_ids.empty()) {
    state.output_projection_ids = input.projection_ids;
  }

  state.score_static_floor = bind_data.score.static_floor;

  state.pushed_filters = input.filters.get();
  if (input.filters && input.filters->HasFilters()) {
    BuildTableFilter(state, bind_data, *input.filters);
  }
  BuildRowFilters(state, bind_data);
  if (!bind_data.plan_cache.deferred) {
    AddDeferredChecks(state, bind_data.search.deferred);
    BuildDualFilters(state, bind_data.search.duals);
  }

  state.rg_size = bind_data.relation.RowGroupSize();
  state.remote = bind_data.relation.store->Remote();
}

void EnsureLookupable(const ScanGlobalState& state, const ScanBindData& ss) {
  if (!state.needs_lookup) {
    return;
  }
  const auto pk_kind = ss.relation.config->pk;
  if (pk_kind == search::PkColumnKind::None) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("inverted index \"", ss.relation.name,
              "\" was created WITH (store_pk = 'none'), so it does not store "
              "row PKs and hits cannot be mapped back to source rows; select "
              "only INCLUDE'd columns, counts or scores through this index"));
  }
  if (pk_kind == search::PkColumnKind::Unable) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("materialising real columns from this view-backed inverted "
              "index is not yet supported -- view body must be a simple "
              "`SELECT * FROM <reader>(literal_args)` over a recognised "
              "fast-path source (read_parquet/csv/json/...)"),
      ERR_HINT("A table on another server needs a primary key, or the index "
               "WITH (key_columns = '...')."));
  }
}

void ClassifyColumnstoreProjections(ScanGlobalState& state,
                                    const ScanBindData& bind_data) {
  if (state.generated_pk_output_idx != duckdb::DConstants::INVALID_INDEX) {
    state.cs_projections.emplace_back(
      irs::ColumnstoreProjection{.output_slot = state.generated_pk_output_idx,
                                 .column_id = term_dict::kPKFieldId});
  }
  if (state.row_number_output_idx != duckdb::DConstants::INVALID_INDEX) {
    state.cs_projections.emplace_back(irs::ColumnstoreProjection{
      .output_slot = state.row_number_output_idx,
      .column_id = term_dict::kPKFieldId,
      .extract_path = {"row_number"},
      .extract_scan_type = duckdb::LogicalType::BIGINT});
  }
  if (state.file_index_output_idx != duckdb::DConstants::INVALID_INDEX) {
    state.cs_projections.emplace_back(irs::ColumnstoreProjection{
      .output_slot = state.file_index_output_idx,
      .column_id = term_dict::kPKFieldId,
      .extract_path = {"file_index"},
      .extract_scan_type = duckdb::LogicalType::UBIGINT});
  }
  if (bind_data.relation.OnTable()) {
    std::vector<std::string_view> path;
    for (duckdb::idx_t proj = 0; proj < state.projected_columns.size();
         ++proj) {
      const auto bind_col = state.projected_columns[proj];
      if (bind_col == duckdb::DConstants::INVALID_INDEX) {
        continue;
      }
      state.lookup_projected_columns[proj] = duckdb::DConstants::INVALID_INDEX;
      if (!state.in_output[proj]) {
        continue;
      }
      const auto col_id = bind_data.columns.ids[bind_col];
      irs::ColumnstoreProjection cp{
        .output_slot = proj,
        .column_id = col_id,
        .output = bind_data.columns.Output(bind_col)};
      if (proj < state.projected_column_indexes.size()) {
        const auto& column_index = state.projected_column_indexes[proj];
        if (column_index.IsPushdownExtract() && column_index.HasChildren()) {
          path.clear();
          DecodeExtractPath(column_index, bind_data.columns.types[bind_col],
                            path);
          if (!path.empty()) {
            cp.extract_path = std::move(path);
            cp.extract_scan_type = column_index.GetScanType();
          }
        }
      }
      state.cs_projections.emplace_back(std::move(cp));
    }
    return;
  }
  std::vector<std::string_view> path;
  for (duckdb::idx_t proj = 0; proj < state.projected_columns.size(); ++proj) {
    const auto bind_col = state.projected_columns[proj];
    if (bind_col == duckdb::DConstants::INVALID_INDEX) {
      continue;
    }
    const auto col_id = bind_data.columns.ids[bind_col];
    const auto* info = bind_data.relation.config->FindColumnInfo(col_id);
    if (info && info->IsStored()) {
      state.lookup_projected_columns[proj] = duckdb::DConstants::INVALID_INDEX;
      if (!state.in_output[proj]) {
        continue;
      }
      irs::ColumnstoreProjection cp{
        .output_slot = proj,
        .column_id = col_id,
        .output = bind_data.columns.Output(bind_col)};
      if (info->store_values && proj < state.projected_column_indexes.size()) {
        const auto& column_index = state.projected_column_indexes[proj];
        if (column_index.IsPushdownExtract() && column_index.HasChildren()) {
          path.clear();
          DecodeExtractPath(column_index, bind_data.columns.types[bind_col],
                            path);
          if (!path.empty()) {
            cp.extract_path = std::move(path);
            cp.extract_scan_type = column_index.GetScanType();
          }
        }
      }
      state.cs_projections.emplace_back(std::move(cp));
      continue;
    }
    if (state.in_output[proj] ||
        (state.pushed_filters &&
         state.pushed_filters->HasFilter(duckdb::ProjectionIndex{proj}))) {
      state.needs_lookup = true;
    } else {
      state.lookup_projected_columns[proj] = duckdb::DConstants::INVALID_INDEX;
    }
  }
}

bool IsLookupServed(const ScanBindData& bind,
                    const duckdb::ColumnIndex& column_index) {
  const auto col_id = FetchableColumn(bind, column_index);
  return col_id && !bind.relation.Stores(*col_id);
}

bool IsStoreServed(const ScanBindData& bind,
                   const duckdb::ColumnIndex& column_index) {
  const auto col_id = FetchableColumn(bind, column_index);
  return col_id && bind.relation.Stores(*col_id);
}

ScanShape DecideShape(const ScanGlobalState& g, const ScanBindData& ss) {
  const bool sampled = g.sampling.do_system_sample;
  if (ss.ts_dict.Active()) {
    if (sampled) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("TABLESAMPLE cannot be combined with ts_dict_agg()"));
    }
    return ScanShape::TsDict;
  }
  const bool score_filter = absl::c_any_of(
    g.col_filters,
    [](const ScanGlobalState::ColFilter& f) { return f.is_score; });
  if (!sampled && !g.has_output_column && !g.needs_lookup && !score_filter) {
    return ScanShape::Count;
  }
  if (!sampled && g.top_k && ss.score.vector && ss.score.order) {
    return ScanShape::Ann;
  }
  if (!sampled && g.top_k && ss.score.text && !g.has_lookup_filter) {
    return ScanShape::TopK;
  }
  if (ss.IsMatchAll() && !ss.offsets.Active() && !ss.score.text &&
      !g.ScanScore() && !g.needs_lookup &&
      (g.has_real_column || g.NumbersRows())) {
    return ScanShape::ColScan;
  }
  return ScanShape::Stream;
}

void WriteVirtualColumns(ScanGlobalState& g, duckdb::idx_t num_rows,
                         duckdb::Vector* scores, duckdb::DataChunk& output) {
  if (g.tableoid_output_idx != duckdb::DConstants::INVALID_INDEX) {
    auto* tableoid_data = duckdb::FlatVector::GetDataMutable<int64_t>(
      output.data[g.tableoid_output_idx]);
    std::fill_n(tableoid_data, num_rows, g.tableoid_value);
  }
  if (g.empty_output_idx != duckdb::DConstants::INVALID_INDEX) {
    duckdb::ConstantVector::SetNull(output.data[g.empty_output_idx],
                                    duckdb::count_t(num_rows));
  }
  if (!g.ScanScore()) {
    return;
  }
  SDB_ASSERT(scores);
  auto& score_out = output.data[g.score_output_idx];
  const auto emit = ScoreEmitOf(g);
  if (emit == ScoreEmit::Identity) {
    score_out.Reference(*scores);
    return;
  }
  SDB_ASSERT(score_out.GetVectorType() == duckdb::VectorType::FLAT_VECTOR);
  const auto* raw = duckdb::FlatVector::GetData<float>(*scores);
  auto* mapped = duckdb::FlatVector::GetDataMutable<float>(score_out);
  for (duckdb::idx_t i = 0; i < num_rows; ++i) {
    mapped[i] = ApplyScoreEmit(emit, raw[i]);
  }
}

void WriteRowPositions(const ScanGlobalState& g, uint32_t seg,
                       std::span<const irs::doc_id_t> docs,
                       duckdb::DataChunk& output) {
  if (g.doc_address_output_idx != duckdb::DConstants::INVALID_INDEX) {
    FillRowPositions(seg, docs, output.data[g.doc_address_output_idx]);
  }
  if (g.row_id_output_idx != duckdb::DConstants::INVALID_INDEX) {
    auto& out = output.data[g.row_id_output_idx];
    if (g.view.version->insertion_order) {
      FillPlaces(*g.view.version, seg, docs.size(), out,
                 [&](duckdb::idx_t i) { return docs[i]; });
    } else {
      FillRowPositions(seg, docs, out);
    }
  }
}

void WriteRowPositions(const ScanGlobalState& g, uint32_t seg,
                       irs::doc_id_t first, const duckdb::SelectionVector* sel,
                       duckdb::idx_t count, duckdb::DataChunk& output) {
  if (g.doc_address_output_idx != duckdb::DConstants::INVALID_INDEX) {
    FillRowPositions(seg, first, sel, count,
                     output.data[g.doc_address_output_idx]);
  }
  if (g.row_id_output_idx != duckdb::DConstants::INVALID_INDEX) {
    auto& out = output.data[g.row_id_output_idx];
    if (g.view.version->insertion_order) {
      FillPlaces(*g.view.version, seg, count, out, [&](duckdb::idx_t i) {
        return first + static_cast<irs::doc_id_t>(sel ? sel->get_index(i) : i);
      });
    } else {
      FillRowPositions(seg, first, sel, count, out);
    }
  }
}

void FetchLocalState::EnsureHitBatcher(const ScanGlobalState& g) {
  if (!hit_batcher) {
    hit_batcher = std::make_unique<irs::HitBatcher>(
      g.cs_projections,
      g.needs_lookup ? term_dict::kPKFieldId : irs::field_limits::invalid(),
      g.ScanScore(), g.remote);
  }
}

void WriteChunkOffsets(FetchLocalState& f, const ScanGlobalState& g,
                       uint32_t seg, std::span<const irs::doc_id_t> docs,
                       duckdb::DataChunk& output) {
  if (f.offsets_entries.empty()) {
    return;
  }
  for (const auto& entry : f.offsets_entries) {
    auto& list_vec = output.data[entry.output_idx];
    list_vec.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
    duckdb::ListVector::SetListSize(list_vec, 0);
    auto& child = duckdb::ListVector::GetChildMutable(list_vec);
    child.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  }
  if (seg != f.offsets_prepped_seg) {
    for (auto& entry : f.offsets_entries) {
      entry.state.Clear();
    }
    OffsetsCollector visitor{f.offsets_entries};
    const auto& seg_query = g.queries[seg];
    SDB_ASSERT(seg_query);
    seg_query->Visit(visitor, irs::kNoBoost);
    f.offsets_prepped_seg = seg;
  }
  for (size_t i = 0; i < docs.size(); ++i) {
    for (auto& entry : f.offsets_entries) {
      FillRowOffsets(entry.state, docs[i], entry.limit, f.offsets_doc_scratch);
      WriteRowOffsets(output.data[entry.output_idx],
                      static_cast<duckdb::idx_t>(i), f.offsets_doc_scratch);
    }
  }
}

std::unique_ptr<irs::explain::Explainer> MakeExplainer(const ScanGlobalState& g,
                                                       uint32_t seg) {
  if (const auto* vs = g.vector_scorer) {
    return std::make_unique<DistanceExplainer>(
      g.reader[seg], *vs, g.Bind().DisplayColumnName(vs->field_id));
  }
  const auto& seg_query = g.queries[seg];
  SDB_ASSERT(seg_query && g.scorer_obj);
  return irs::explain::MakePlan(*seg_query, *g.scorer_obj, g.explain_stats,
                                *g.filter);
}

void WriteChunkExplain(FetchLocalState& f, const ScanGlobalState& g,
                       uint32_t seg, std::span<const irs::doc_id_t> docs,
                       const duckdb::Vector* scores,
                       duckdb::DataChunk& output) {
  if (!g.ScanExplain()) {
    return;
  }
  f.explain_rows.clear();
  if (seg != f.explain_seg) {
    f.explainer = MakeExplainer(g, seg);
    f.explain_seg = seg;
  }
  const auto* returned =
    scores ? duckdb::FlatVector::GetData<irs::score_t>(*scores) : nullptr;
  irs::containers::ReserveMore(f.explain_rows, docs.size());
  for (size_t i = 0; i < docs.size(); ++i) {
    f.explain_rows.push_back(f.explainer->Explain(
      docs[i],
      returned ? std::optional<irs::score_t>{returned[i]} : std::nullopt));
  }
  WriteExplanations(f.explain_rows, g.Bind(),
                    output.data[g.explain_output_idx]);
}

void BuildOffsetsOutputs(ScanGlobalState& g) {
  for (const auto& req : g.Bind().offsets.requests) {
    if (req.bind_column == duckdb::DConstants::INVALID_INDEX) {
      continue;
    }
    const auto slot = g.bind_slots[req.bind_column];
    if (slot == duckdb::DConstants::INVALID_INDEX) {
      continue;
    }
    g.offsets_outputs.push_back(
      {.slot = slot, .field = req.column_id, .limit = req.limit});
  }
}

void FetchLocalState::BindOffsets(const ScanGlobalState& g) {
  offsets_entries.reserve(g.offsets_outputs.size());
  for (const auto& output : g.offsets_outputs) {
    offsets_entries.push_back(
      {.output_idx = output.slot, .id = output.field, .limit = output.limit});
  }
}

void BuildFetchedCopy(ScanGlobalState& g) {
  const auto columns = g.projected_types.size();
  g.fetched_copy.assign(columns, FetchedCopy::Null);
  const auto produced = [&](duckdb::idx_t slot) {
    if (slot < columns) {
      g.fetched_copy[slot] = FetchedCopy::Copy;
    }
  };
  produced(g.score_output_idx);
  produced(g.explain_output_idx);
  produced(g.tableoid_output_idx);
  produced(g.doc_address_output_idx);
  produced(g.row_id_output_idx);
  for (const auto& output : g.offsets_outputs) {
    produced(output.slot);
  }
  for (const auto& projection : g.cs_projections) {
    produced(projection.output_slot);
  }
  if (!g.needs_lookup) {
    return;
  }
  for (duckdb::idx_t slot = 0; slot != columns; ++slot) {
    if (g.lookup_projected_columns[slot] != duckdb::DConstants::INVALID_INDEX) {
      g.fetched_copy[slot] = FetchedCopy::Skip;
    }
  }
}

duckdb::idx_t EmitReadyBatch(duckdb::ClientContext&, ScanGlobalState& g,
                             FetchLocalState& f, duckdb::DataChunk& output) {
  SDB_IF_FAILURE("SearchIncludeFetchFault") {
    if (!g.cs_projections.empty()) {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
  }
  f.pk_column = nullptr;
  const auto batch = f.hit_batcher->Emit(output);
  if (batch.pk) {
    SDB_IF_FAILURE("SearchPkFetchFault") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
    batch.pk->Flatten();
    f.pk_column = batch.pk;
  }
  WriteChunkOffsets(f, g, batch.seg, batch.docs, output);
  WriteChunkExplain(f, g, batch.seg, batch.docs, batch.score_vec, output);
  WriteRowPositions(g, batch.seg, batch.docs, output);
  WriteVirtualColumns(g, batch.count, batch.score_vec, output);
  if (g.ScanScore() && g.vector_scorer && g.vector_scorer->PerRow()) {
    NullMissingDistances(output.data[g.score_output_idx], batch.count);
  }
  return batch.count;
}

duckdb::idx_t FinalizeBatch(duckdb::ClientContext& ctx, ScanGlobalState& g,
                            FetchLocalState& f, duckdb::DataChunk& output,
                            duckdb::idx_t collected) {
  if (collected == 0 || !g.needs_lookup) {
    return collected;
  }
  if (!f.index_source) {
    f.index_source = ProfileLookup(
      g.profile.get(),
      MakeIndexSource(ctx, g.Bind(), g.view.manifest,
                      g.lookup_projected_columns, g.projected_types,
                      const_cast<duckdb::TableFilterSet*>(g.pushed_filters)));
  }
  SDB_ASSERT(f.pk_column);
  const auto rows =
    f.index_source->Materialize(ctx, *f.pk_column, collected, output);
  return rows;
}

}  // namespace sdb::connector
