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

#include "connector/functions/ts_query.hpp"

#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/extension_type_info.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/execution/expression_executor_state.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/cast/bound_cast_data.hpp>
#include <iresearch/function/cast/default_casts.hpp>
#include <iresearch/function/combine_types_rule.hpp>
#include <iresearch/function/function_set.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/main/builtins.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/optimizer/optimizer_pass.hpp>
#include <iresearch/pg/catalog/builtin_types.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/logical_operator_visitor.hpp>
#include <iresearch/search/scorers/unscored.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <optional>

#include "connector/functions/search.hpp"
#include "connector/functions/ts_common.hpp"
#include "connector/functions/ts_query_codec.hpp"
#include "connector/optimizer/iresearch_plan.hpp"
#include "connector/optimizer/searched_ctes.hpp"

namespace sdb::connector {
namespace {

duckdb::LogicalType MakeTSQueryStructType(catalog::Oid oid,
                                          std::string_view name) {
  duckdb::child_list_t<duckdb::LogicalType> children;
  children.emplace_back("text", duckdb::LogicalType::VARCHAR);
  children.emplace_back("tokenizer", duckdb::LogicalType::VARCHAR);
  children.emplace_back("boost", duckdb::LogicalType::FLOAT);
  children.emplace_back("slop", duckdb::LogicalType::USMALLINT);
  children.emplace_back("scorer", duckdb::LogicalType::VARCHAR);
  children.emplace_back("merge", duckdb::LogicalType::UTINYINT);
  children.emplace_back("min_match", duckdb::LogicalType::UINTEGER);
  return duckdb::LogicalType::Builtin(
    duckdb::LogicalType::STRUCT(std::move(children)), oid, std::string{name});
}

const duckdb::LogicalType& MakeModifierTSQueryType() {
  static const auto type = MakeTSQueryStructType(irs::pg::kSdbTsqueryModifier,
                                                 kModifierTSQueryTypeName);
  return type;
}

duckdb::LogicalType WithModifier(duckdb::Value value) {
  auto info = std::make_unique<duckdb::ExtensionTypeInfo>();
  info->modifiers.emplace_back(std::move(value));
  return MakeModifierTSQueryType().WithExtensionInfo(std::move(info));
}

struct TSQueryCastData final : duckdb::BoundCastData {
  explicit TSQueryCastData(TSQueryParts parts) : parts{std::move(parts)} {}

  TSQueryParts parts;
  uint32_t written_branches = 0;

  std::unique_ptr<duckdb::BoundCastData> Copy() const final {
    return std::make_unique<TSQueryCastData>(*this);
  }
};

const duckdb::Value* TryGetTypeModifier(const duckdb::LogicalType& type) {
  if (type.Oid() != irs::pg::kSdbTsqueryModifier || !type.HasExtensionInfo()) {
    return nullptr;
  }
  const auto& mods = type.GetExtensionInfo()->modifiers;
  if (mods.empty() || mods[0].value.IsNull()) {
    return nullptr;
  }
  return &mods[0].value;
}

bool HasTokenizerModifier(const duckdb::LogicalType& type) {
  const auto* mod = TryGetTypeModifier(type);
  return mod && mod->type().id() == duckdb::LogicalTypeId::VARCHAR;
}

bool HasSlopModifier(const duckdb::LogicalType& type) {
  const auto* mod = TryGetTypeModifier(type);
  return mod && mod->type().id() == duckdb::LogicalTypeId::BIGINT;
}

bool HasScoreModifier(const duckdb::LogicalType& type) {
  const auto* mod = TryGetTypeModifier(type);
  return mod && mod->type().id() == duckdb::LogicalTypeId::BLOB;
}

TSQueryRowView ComposeParts(const TSQueryRowView& inner,
                            const TSQueryParts& outer) {
  TSQueryRowView parts = inner;
  parts.boost = ClampedBoost(double{inner.boost} * outer.boost);
  if (!outer.tokenizer.empty()) {
    parts.tokenizer = outer.tokenizer;
  }
  if (outer.slop != 0) {
    if (inner.slop != 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("::slop specified more than once"),
                      ERR_HINT("Apply ::slop(N) at most once per phrase."));
    }
    parts.slop = outer.slop;
  }
  if (!outer.scorer.empty()) {
    parts.scorer = outer.scorer;
  }
  if (outer.merge != TSQueryMerge::Default) {
    parts.merge = outer.merge;
  }
  if (outer.min_match != 0) {
    parts.min_match = outer.min_match;
  }
  return parts;
}

[[noreturn]] bool ThrowingTokenizeCast(duckdb::Vector&, duckdb::Vector&,
                                       duckdb::idx_t, duckdb::CastParameters&) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("::tokenize(...) is only meaningful inside an `@@` match "
            "against an inverted-indexed column."));
}

[[noreturn]] bool ThrowingSlopCast(duckdb::Vector&, duckdb::Vector&,
                                   duckdb::idx_t, duckdb::CastParameters&) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("::slop(N) is only meaningful inside an `@@` match "
                          "against an inverted-indexed column."));
}

[[noreturn]] bool ThrowingPredicateScoreCast(duckdb::Vector&, duckdb::Vector&,
                                             duckdb::idx_t,
                                             duckdb::CastParameters&) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("::score(...) is only meaningful on a predicate the inverted "
            "index answers."),
    ERR_HINT("A predicate the index does not answer, such as IN (subquery), "
             "is checked after the search and adds nothing to the score: "
             "remove ::score from it."));
}

[[noreturn]] bool ThrowingMinMatchCast(duckdb::Vector&, duckdb::Vector&,
                                       duckdb::idx_t, duckdb::CastParameters&) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("::min_match(K) is only meaningful on an OR of "
                          "predicates the inverted index answers."));
}

const duckdb::Expression* SqlMinMatchOperand(const duckdb::Expression& expr) {
  if (!duckdb::BoundCastExpression::IsCast(expr) ||
      !TryGetMinMatchModifier(expr.GetReturnType())) {
    return nullptr;
  }
  const auto& operand = PeelGroupModifiers(duckdb::BoundCastExpression::Child(
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expr)));
  if (operand.GetReturnType().id() != duckdb::LogicalTypeId::BOOLEAN) {
    return nullptr;
  }
  return &operand;
}

TSQueryCastData* MinMatchCastData(duckdb::BoundFunctionExpression& cast) {
  auto data =
    duckdb::BoundCastExpression::GetBoundCastMutable(cast).GetCastData();
  return data ? &irs::utils::downCast<TSQueryCastData>(*data) : nullptr;
}

duckdb::Expression* ModifiedOperand(duckdb::Expression& expr) {
  if (!duckdb::BoundCastExpression::IsCast(expr)) {
    return nullptr;
  }
  auto& operand = *duckdb::BoundCastExpression::ChildMutable(
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expr));
  if (!TryGetTypeModifier(expr.GetReturnType()) &&
      !TryGetTypeModifier(operand.GetReturnType())) {
    return nullptr;
  }
  return &operand;
}

duckdb::Expression* WrittenBranches(duckdb::Expression& operand) {
  auto* node = &operand;
  while (auto* next = ModifiedOperand(*node)) {
    node = next;
  }
  return node->GetExpressionClass() ==
             duckdb::ExpressionClass::BOUND_CONJUNCTION
           ? node
           : nullptr;
}

[[noreturn]] bool ThrowingScoreCast(duckdb::Vector&, duckdb::Vector&,
                                    duckdb::idx_t, duckdb::CastParameters&) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("::score(...) is only meaningful inside an `@@` match "
            "against an inverted-indexed column."));
}

template<typename T>
void WriteFlat(duckdb::Vector& vec, duckdb::idx_t row, T value) {
  duckdb::FlatVector::GetDataMutable<T>(vec)[row] = value;
}

void WriteStr(duckdb::Vector& vec, duckdb::idx_t row, std::string_view value) {
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec)[row] =
    duckdb::StringVector::AddString(vec, value.data(), value.size());
}

void WriteStrOrNull(duckdb::Vector& vec, duckdb::idx_t row,
                    std::string_view value) {
  if (value.empty()) {
    duckdb::FlatVector::SetNull(vec, row, true);
  } else {
    WriteStr(vec, row, value);
  }
}

template<typename T>
std::optional<T> ReadFlat(const duckdb::Vector& vec, duckdb::idx_t row) {
  if (duckdb::FlatVector::IsNull(vec, row)) {
    return std::nullopt;
  }
  return duckdb::FlatVector::GetData<T>(vec)[row];
}

std::optional<std::string_view> ReadStr(const duckdb::Vector& vec,
                                        duckdb::idx_t row) {
  if (duckdb::FlatVector::IsNull(vec, row)) {
    return std::nullopt;
  }
  const auto& s = duckdb::FlatVector::GetData<duckdb::string_t>(vec)[row];
  return s.AsView();
}

struct TSQueryStructWriter {
  duckdb::Vector& text;
  duckdb::Vector& tokenizer;
  duckdb::Vector& boost;
  duckdb::Vector& slop;
  duckdb::Vector& scorer;
  duckdb::Vector& merge;
  duckdb::Vector& min_match;

  explicit TSQueryStructWriter(duckdb::Vector& result)
    : text{duckdb::StructVector::GetEntries(result)[kTSQueryTextChild]},
      tokenizer{
        duckdb::StructVector::GetEntries(result)[kTSQueryTokenizerChild]},
      boost{duckdb::StructVector::GetEntries(result)[kTSQueryBoostChild]},
      slop{duckdb::StructVector::GetEntries(result)[kTSQuerySlopChild]},
      scorer{duckdb::StructVector::GetEntries(result)[kTSQueryScorerChild]},
      merge{duckdb::StructVector::GetEntries(result)[kTSQueryMergeChild]},
      min_match{
        duckdb::StructVector::GetEntries(result)[kTSQueryMinMatchChild]} {}

  template<typename Str>
  void Write(duckdb::idx_t row, const TSQueryFields<Str>& parts) {
    WriteStr(text, row, parts.text);
    WriteStr(tokenizer, row, parts.tokenizer);
    WriteFlat(boost, row, parts.boost);
    WriteFlat(slop, row, parts.slop);
    WriteStrOrNull(scorer, row, parts.scorer);
    WriteFlat(merge, row, static_cast<uint8_t>(parts.merge));
    WriteFlat(min_match, row, parts.min_match);
  }
};

std::optional<TSQueryRowView> ReadTSQueryRow(const duckdb::Vector& vec,
                                             duckdb::idx_t row) {
  if (duckdb::FlatVector::IsNull(vec, row)) {
    return std::nullopt;
  }
  auto& entries = duckdb::StructVector::GetEntries(vec);
  const auto text = ReadStr(entries[kTSQueryTextChild], row);
  if (!text) {
    return std::nullopt;
  }
  TSQueryRowView parts;
  parts.text = *text;
  if (auto v = ReadStr(entries[kTSQueryTokenizerChild], row)) {
    parts.tokenizer = *v;
  }
  if (auto v = ReadFlat<float>(entries[kTSQueryBoostChild], row)) {
    parts.boost = *v;
  }
  if (auto v = ReadFlat<uint16_t>(entries[kTSQuerySlopChild], row)) {
    parts.slop = *v;
  }
  if (auto v = ReadStr(entries[kTSQueryScorerChild], row)) {
    parts.scorer = *v;
  }
  if (auto v = ReadFlat<uint32_t>(entries[kTSQueryMinMatchChild], row)) {
    parts.min_match = *v;
  }
  if (auto v = ReadFlat<uint8_t>(entries[kTSQueryMergeChild], row)) {
    parts.merge = static_cast<TSQueryMerge>(*v);
  }
  return parts;
}

bool TSQueryFromStringCast(duckdb::Vector& source, duckdb::Vector& result,
                           duckdb::idx_t count,
                           duckdb::CastParameters& params) {
  const auto& data = irs::utils::downCast<TSQueryCastData>(*params.cast_data);
  auto src = source.Values<duckdb::string_t>();
  TSQueryStructWriter writer{result};
  for (duckdb::idx_t i = 0; i < count; ++i) {
    auto value = src[i];
    if (!value.IsValid()) {
      duckdb::FlatVector::SetNull(result, i, true);
      continue;
    }
    TSQueryRowView parts;
    parts.text = value.GetValue().AsView();
    writer.Write(i, ComposeParts(parts, data.parts));
  }
  return true;
}

bool TSQueryFromBlobCast(duckdb::Vector& source, duckdb::Vector& result,
                         duckdb::idx_t count, duckdb::CastParameters& params) {
  auto src = source.Values<duckdb::string_t>();
  for (duckdb::idx_t i = 0; i < count; ++i) {
    const auto value = src[i];
    if (value.IsValid() &&
        !duckdb::Value::StringIsValid(value.GetValue().GetData(),
                                      value.GetValue().GetSize())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
        ERR_MSG("BYTEA that is not valid UTF-8 cannot be cast to TSQUERY"),
        ERR_HINT("Match the BYTEA value in an @@ match instead, e.g. "
                 "col @@ '\\xff61'::bytea."));
    }
  }
  return TSQueryFromStringCast(source, result, count, params);
}

duckdb::BoundCastInfo BindTSQueryFromStringCast(
  duckdb::BindCastInput&, const duckdb::LogicalType& source,
  const duckdb::LogicalType& target) {
  if (HasTokenizerModifier(target)) {
    return duckdb::BoundCastInfo(ThrowingTokenizeCast);
  }
  if (HasSlopModifier(target)) {
    return duckdb::BoundCastInfo(ThrowingSlopCast);
  }
  if (HasScoreModifier(target)) {
    return duckdb::BoundCastInfo(ThrowingScoreCast);
  }
  return {source.id() == duckdb::LogicalTypeId::BLOB ? TSQueryFromBlobCast
                                                     : TSQueryFromStringCast,
          std::make_unique<TSQueryCastData>(TSQueryPartsForType(target, {}))};
}

bool TSQueryBoostCast(duckdb::Vector& source, duckdb::Vector& result,
                      duckdb::idx_t count, duckdb::CastParameters& params) {
  const auto& data = irs::utils::downCast<TSQueryCastData>(*params.cast_data);
  source.Flatten();
  TSQueryStructWriter writer{result};
  for (duckdb::idx_t i = 0; i < count; ++i) {
    auto parts = ReadTSQueryRow(source, i);
    if (!parts) {
      duckdb::FlatVector::SetNull(result, i, true);
      continue;
    }
    writer.Write(i, ComposeParts(*parts, data.parts));
  }
  return true;
}

duckdb::BoundCastInfo BindTSQueryBoostCast(duckdb::BindCastInput&,
                                           const duckdb::LogicalType&,
                                           const duckdb::LogicalType& target) {
  return {TSQueryBoostCast,
          std::make_unique<TSQueryCastData>(TSQueryPartsForType(target, {}))};
}

bool TSQueryToVarcharCast(duckdb::Vector& source, duckdb::Vector& result,
                          duckdb::idx_t count, duckdb::CastParameters&) {
  source.Flatten();
  std::string scratch;
  for (duckdb::idx_t i = 0; i < count; ++i) {
    auto parts = ReadTSQueryRow(source, i);
    if (!parts) {
      duckdb::FlatVector::SetNull(result, i, true);
      continue;
    }
    const auto rendered = RenderTSQueryValueText(*parts, scratch);
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result)[i] =
      duckdb::StringVector::AddString(result, rendered);
  }
  return true;
}

duckdb::BoundCastInfo BindTSQueryToVarcharCast(
  duckdb::BindCastInput&, const duckdb::LogicalType& source,
  const duckdb::LogicalType&) {
  if (HasTokenizerModifier(source)) {
    return duckdb::BoundCastInfo(ThrowingTokenizeCast);
  }
  if (HasSlopModifier(source)) {
    return duckdb::BoundCastInfo(ThrowingSlopCast);
  }
  if (HasScoreModifier(source)) {
    return duckdb::BoundCastInfo(ThrowingScoreCast);
  }
  return duckdb::BoundCastInfo(TSQueryToVarcharCast);
}

std::unique_ptr<duckdb::FunctionData> TSQueryBoostBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto factor = input.TryGetConstant(1);
  if (!factor || (!factor->IsNull() && factor->GetValue<double>() < 0.0)) {
    input.GetBoundFunction().SetFallible();
  }
  return nullptr;
}

void TSQueryBoostFn(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  const auto count = args.size();
  args.Flatten();
  const auto* factors = duckdb::FlatVector::GetData<double>(args.data[1]);
  TSQueryStructWriter writer{result};
  for (duckdb::idx_t i = 0; i < count; ++i) {
    auto parts = ReadTSQueryRow(args.data[0], i);
    if (!parts || duckdb::FlatVector::IsNull(args.data[1], i)) {
      duckdb::FlatVector::SetNull(result, i, true);
      continue;
    }
    const auto factor = factors[i];
    if (factor < 0.0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("boost factor must be >= 0, got ", factor),
                      ERR_HINT("Example: ts_phrase('text') ^ 2.0."));
    }
    writer.Write(i, ComposeParts(*parts, {.boost = ClampedBoost(factor)}));
  }
}

// Folds ts_* constructor/operator/parser calls into TSQUERY constants whose
// text is the rendered SQL form. Registered as a pre-optimize hook so it runs
// before the anchored iresearch claim regardless of which built-in optimizers
// are enabled. `^` (TSQueryBoostFn) is a real value function: excluded here,
// folded by the expression rewriter instead.
class TSQueryFoldVisitor final : public duckdb::LogicalOperatorVisitor {
 public:
  explicit TSQueryFoldVisitor(duckdb::ClientContext& context)
    : _context{context} {}

  void VisitExpression(std::unique_ptr<duckdb::Expression>* slot) final {
    const duckdb::BoundFunctionExpression* call = nullptr;
    if ((*slot)->GetExpressionClass() ==
        duckdb::ExpressionClass::BOUND_FUNCTION) {
      const auto& func =
        irs::utils::downCast<duckdb::BoundFunctionExpression>(**slot);
      const auto& name = func.Function().GetName().GetIdentifierName();
      const auto op = ClassifyTSQueryFunction(name);
      if (irs::pg::IsTsquery(func.GetReturnType()) &&
          op != TSQueryOp::Unknown && op != TSQueryOp::Boost) {
        call = &func;
      } else if (func.GetReturnType().id() == duckdb::LogicalTypeId::FLOAT) {
        if (const auto* anchor = optimizer::ScoreAnchor(func)) {
          _score_anchors.push_back(anchor->Binding());
        }
      } else if (IsIndexOnlyPredicateName(name) || ModifiedOperand(**slot)) {
        duckdb::ExpressionIterator::VisitExpression<
          duckdb::BoundColumnRefExpression>(
          func, [&](const duckdb::BoundColumnRefExpression& ref) {
            _searched_columns.push_back(ref.Binding());
          });
      }
    }
    const auto outer = _keep;
    if (call && !outer) {
      if (auto folded = TryFoldTSQueryCall(_context, *call)) {
        *slot =
          std::make_unique<duckdb::BoundConstantExpression>(std::move(*folded));
        return;
      }
      _keep = true;
    }
    VisitExpressionChildren(**slot);
    _keep = outer;
    RecordWrittenMinMatchBranches(**slot);
  }

  void VisitOperator(duckdb::LogicalOperator& op) final {
    _has_ctes |=
      op.type == duckdb::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE;
    LogicalOperatorVisitor::VisitOperator(op);
  }

  std::span<const duckdb::ColumnBinding> ScoreAnchors() const noexcept {
    return _score_anchors;
  }

  std::span<const duckdb::ColumnBinding> SearchedColumns() const noexcept {
    return _searched_columns;
  }

  bool HasCtes() const noexcept { return _has_ctes; }

 private:
  duckdb::ClientContext& _context;
  bool _keep = false;
  bool _has_ctes = false;
  std::vector<duckdb::ColumnBinding> _score_anchors;
  std::vector<duckdb::ColumnBinding> _searched_columns;
};

class ScoredPredicateGuard final : public duckdb::LogicalOperatorVisitor {
 public:
  explicit ScoredPredicateGuard(
    duckdb::LogicalOperator& plan, duckdb::ClientContext& context,
    std::span<const duckdb::ColumnBinding> score_anchors)
    : _claims{plan, context, score_anchors} {
    VisitOperator(plan);
    _claims.MarkAnswered();
  }

  void VisitExpression(std::unique_ptr<duckdb::Expression>* slot) final {
    GuardConjuncts(**slot);
  }

 private:
  void GuardConjuncts(duckdb::Expression& expr) {
    if (expr.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_AND) {
      for (auto& child :
           irs::utils::downCast<duckdb::BoundConjunctionExpression>(expr)
             .GetChildrenMutable()) {
        GuardConjuncts(*child);
      }
      return;
    }
    std::vector<optimizer::GuardMark> marks;
    Guard(expr, false, marks);
    if (!marks.empty()) {
      _claims.Ask(expr, std::move(marks));
    }
  }

  void Guard(duckdb::Expression& expr, bool modified,
             std::vector<optimizer::GuardMark>& marks) {
    if (expr.GetExpressionClass() ==
        duckdb::ExpressionClass::BOUND_CONJUNCTION) {
      for (auto& child :
           irs::utils::downCast<duckdb::BoundConjunctionExpression>(expr)
             .GetChildrenMutable()) {
        Guard(*child, false, marks);
      }
      return;
    }
    if (auto* operand = ModifiedOperand(expr)) {
      const auto& type = expr.GetReturnType();
      if (const auto scorer = TryGetScoreModifier(type);
          scorer && *scorer == irs::Unscored::type_name()) {
        return;
      }
      if (TryGetMergeModifier(type) && _claims.Scored(*operand)) {
        if (auto* branches = WrittenBranches(*operand)) {
          marks.push_back(
            {.node = branches, .guard = duckdb::RewriteGuard::FIXED_CHILDREN});
        }
      }
      Guard(*operand, true, marks);
      return;
    }
    if (expr.GetReturnType().id() == duckdb::LogicalTypeId::BOOLEAN &&
        _claims.Scored(expr)) {
      marks.push_back({
        .node = &expr,
        .guard = duckdb::RewriteGuard::SCORED,
        .in_place = !modified && !ContainsIndexOnlyPredicate(expr),
      });
    }
  }

  optimizer::SearchClaims _claims;
};

void PrepareSearchRewrites(duckdb::OptimizerPassInput& input,
                           std::unique_ptr<duckdb::LogicalOperator>& plan) {
  if (plan) {
    TSQueryFoldVisitor fold{input.context};
    fold.VisitOperator(*plan);
    if (const auto anchors = fold.ScoreAnchors(); !anchors.empty()) {
      ScoredPredicateGuard{*plan, input.context, anchors};
    }
    if (const auto searched = fold.SearchedColumns();
        fold.HasCtes() && !searched.empty()) {
      optimizer::MarkSearchedCtes(*plan, searched);
    }
  }
}

[[noreturn]] void TSQueryStubFn(duckdb::DataChunk& /*args*/,
                                duckdb::ExpressionState& /*state*/,
                                duckdb::Vector& /*result*/) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("TSQUERY expression evaluated outside an `@@` match against an "
            "inverted-indexed column."));
}

duckdb::ScalarFunction TSQConstructor(std::vector<duckdb::LogicalType> args) {
  return duckdb::ScalarFunction(std::move(args), MakeTSQueryType(),
                                TSQueryStubFn);
}

duckdb::ScalarFunction TSQConstructor(duckdb::Identifier name,
                                      std::vector<duckdb::LogicalType> args) {
  return duckdb::ScalarFunction(std::move(name), std::move(args),
                                MakeTSQueryType(), TSQueryStubFn);
}

void RegisterTSQueryTypes(duckdb::BuiltinFunctions& loader) {
  loader.AddType(kTSQueryTypeName, MakeTSQueryType(), irs::pg::kTsquery);

  // `tokenize(<analyzer-name>)` is a parameterized type registered as
  // a TSQUERY variant. The bind function consumes a single VARCHAR
  // modifier and stores it in ExtensionTypeInfo so the filter builder
  // can route the inner expression through the named analyzer instead
  // of the ambient one. The modifier travels with the LogicalType into
  // BoundCastExpression.return_type; every tokenize-modifier cast
  // throws at runtime, so the cast expression always survives binding
  // and constant folding for the walker to dispatch at `@@`.
  loader.AddType(
    kTokenizerTypeName, MakeTSQueryType(), irs::pg::kSdbTokenize,
    +[](duckdb::BindLogicalTypeInput& input) -> duckdb::LogicalType {
      const auto& modifiers = input.modifiers;
      if (modifiers.size() != 1) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("tokenize(<analyzer-name>) requires exactly "
                                "one VARCHAR argument"));
      }
      const auto& v = modifiers[0].GetValue();
      if (!v.IsNull() && v.type().id() != duckdb::LogicalTypeId::VARCHAR) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("tokenize() argument must be a VARCHAR "
                                "analyzer name or NULL"));
      }
      // NULL is sugar for 'keyword' -- both mean "no tokenisation,
      // treat the bytes as a single raw term". Normalize to a literal
      // 'keyword' so the filter builder's existing identity branch
      // handles it without a separate null-check path.
      // The type is TSQUERY_MODIFIER, not TSQUERY, so a
      // `<TSQ-typed expr>::tokenize(...)` cast isn't dropped as a cast to
      // the same type. Modifier types with different modifier VALUES (or
      // value types -- DOUBLE for boost, VARCHAR for tokenize) compare
      // unequal, so chained `::boost(K)::tokenize(n)` casts survive too.
      // The cost-0 casts registered below let modifier-typed expressions
      // flow back into TSQUERY-expecting overloads (`@@`, `||`, `&&`,
      // `##`, ...) transparently.
      return WithModifier(
        v.IsNull() ? duckdb::Value(irs::KeywordTokenizer::type_name()) : v);
    });

  // `boost(<factor>)` parameterised type: parallel to tokenize, with
  // a DOUBLE modifier instead of VARCHAR. The modifier value type is
  // what distinguishes boost from tokenize on the shared
  // TSQUERY_MODIFIER type.
  loader.AddType(
    kBoostTypeName, MakeTSQueryType(), irs::pg::kSdbBoost,
    +[](duckdb::BindLogicalTypeInput& input) -> duckdb::LogicalType {
      const auto& modifiers = input.modifiers;
      if (modifiers.size() != 1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("boost(<factor>) requires exactly one numeric argument"));
      }
      auto factor =
        modifiers[0].GetValue().DefaultCastAs(duckdb::LogicalType::DOUBLE);
      if (factor.IsNull()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("boost() factor must be non-null"));
      }
      if (factor.GetValue<double>() < 0.0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("boost() factor must be >= 0, got ",
                                factor.GetValue<double>()));
      }
      return WithModifier(std::move(factor));
    });

  // `slop(<budget>)` parameterized type: parallel to tokenize/boost,
  // with a BIGINT modifier. The budget has no struct child to fold
  // into, so every slop-modifier cast throws at runtime (see the
  // HasSlopModifier guards in the cast binders); the surviving cast
  // is dispatched by the filter builder, which consumes the budget
  // on phrase leaves and rejects it everywhere else.
  loader.AddType(
    kSlopTypeName, MakeTSQueryType(), irs::pg::kSdbSlop,
    +[](duckdb::BindLogicalTypeInput& input) -> duckdb::LogicalType {
      const auto& modifiers = input.modifiers;
      if (modifiers.size() != 1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("slop(<budget>) requires exactly one integer argument"));
      }
      const auto raw = modifiers[0].GetValue();
      duckdb::Value budget;
      if (!TryCastExactInt64(raw, budget)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("slop() budget must be a non-null integer, "
                                "got ",
                                raw.ToString()));
      }
      if (budget.GetValue<int64_t>() < 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("slop() budget must be >= 0, got ",
                                budget.GetValue<int64_t>()));
      }
      return WithModifier(std::move(budget));
    });

  loader.AddType(
    kMergeTypeName, MakeTSQueryType(), irs::pg::kSdbMerge,
    +[](duckdb::BindLogicalTypeInput& input) -> duckdb::LogicalType {
      const auto& modifiers = input.modifiers;
      if (modifiers.size() != 1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("merge(<policy>) requires exactly one policy name, e.g. "
                  "merge('max')"));
      }
      const auto raw = modifiers[0].GetValue();
      if (raw.IsNull() || raw.type().id() != duckdb::LogicalTypeId::VARCHAR) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("merge() argument must be a VARCHAR policy name"),
          ERR_HINT("One of 'default', 'sum', 'max'."));
      }
      const auto name = raw.GetValue<std::string>();
      const auto merge =
        magic_enum::enum_cast<TSQueryMerge>(name, magic_enum::case_insensitive);
      if (!merge) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("unknown merge policy '", name, "'"),
                        ERR_HINT("One of 'default', 'sum', 'max'."));
      }
      return WithModifier(
        duckdb::Value::UTINYINT(static_cast<uint8_t>(*merge)));
    });

  loader.AddType(
    kMinMatchTypeName, MakeTSQueryType(), irs::pg::kSdbMinMatch,
    +[](duckdb::BindLogicalTypeInput& input) -> duckdb::LogicalType {
      const auto& modifiers = input.modifiers;
      if (modifiers.size() != 1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("min_match(<count>) requires exactly one integer argument"));
      }
      const auto raw = modifiers[0].GetValue();
      duckdb::Value count;
      if (!TryCastExactInt64(raw, count)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("min_match() count must be a non-null "
                                "integer, got ",
                                raw.ToString()));
      }
      const auto value = count.GetValue<int64_t>();
      if (value < 1) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("min_match() count must be >= 1, got ", value));
      }
      if (value > std::numeric_limits<uint32_t>::max()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("min_match() count too large: ", value, " (at most ",
                  std::numeric_limits<uint32_t>::max(), ")"));
      }
      return WithModifier(
        duckdb::Value::UINTEGER(static_cast<uint32_t>(value)));
    });

  loader.AddType(
    kScoreTypeName, MakeTSQueryType(), irs::pg::kSdbScore,
    +[](duckdb::BindLogicalTypeInput& input) -> duckdb::LogicalType {
      const auto& modifiers = input.modifiers;
      if (modifiers.size() != 1) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("score(<scorer>) requires exactly one "
                                "scorer expression, e.g. score('bm25(1.2, "
                                "0.75)')"));
      }
      const auto raw = modifiers[0].GetValue();
      std::string encoded{irs::Unscored::type_name()};
      if (!raw.IsNull()) {
        if (raw.type().id() != duckdb::LogicalTypeId::VARCHAR) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("score() argument must be a VARCHAR scorer "
                                  "expression, or NULL to leave the subtree "
                                  "unscored"));
        }
        auto expr = raw.GetValue<std::string>();
        if (expr.empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("score() scorer expression must not be empty"),
            ERR_HINT("Use score(NULL) to exclude the subtree from scoring."));
        }
        if (!input.context) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("score(<scorer>) cannot be bound in this context"));
        }
        encoded = std::move(expr);
      }
      return WithModifier(duckdb::Value::BLOB_RAW(std::move(encoded)));
    });
}

void RegisterTSQueryAliasCasts(duckdb::BuiltinFunctions& loader) {
  const auto tsq = MakeTSQueryType();
  const auto modifier = MakeModifierTSQueryType();

  for (const auto& target : {tsq, modifier}) {
    loader.AddCastFunction(duckdb::LogicalType::VARCHAR, target,
                           BindTSQueryFromStringCast, 50);
    loader.AddCastFunction(duckdb::LogicalType::BLOB, target,
                           BindTSQueryFromStringCast, 50);
    loader.AddCastFunction(
      duckdb::LogicalType::SQLNULL, target,
      duckdb::BoundCastInfo(duckdb::DefaultCasts::TryVectorNullCast), 149);
    loader.AddCastFunction(target, duckdb::LogicalType::VARCHAR,
                           BindTSQueryToVarcharCast, 100);
  }
  loader.AddCastFunction(tsq, modifier, BindTSQueryBoostCast, 0);
  loader.AddCastFunction(modifier, tsq, BindTSQueryBoostCast, 0);
  loader.AddCastFunction(modifier, modifier, BindTSQueryBoostCast, 0);
}

void RegisterTSQueryBoolCasts(duckdb::BuiltinFunctions& loader) {
  auto bool_cast_bind =
    +[](duckdb::BindCastInput&, const duckdb::LogicalType&,
        const duckdb::LogicalType&) -> duckdb::BoundCastInfo {
    return duckdb::BoundCastInfo(+[](duckdb::Vector&, duckdb::Vector&,
                                     duckdb::idx_t,
                                     duckdb::CastParameters&) -> bool {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("BOOLEAN -> TSQUERY: only meaningful inside TSQUERY context"));
    });
  };
  loader.AddCastFunction(duckdb::LogicalType::BOOLEAN, MakeTSQueryType(),
                         bool_cast_bind,
                         /*implicit_cast_cost=*/50);

  auto boost_bool_cast_bind =
    +[](duckdb::BindCastInput&, const duckdb::LogicalType& source,
        const duckdb::LogicalType& target) -> duckdb::BoundCastInfo {
    const auto annotation = [](duckdb::cast_function_t function,
                               std::unique_ptr<duckdb::BoundCastData> data =
                                 nullptr) {
      duckdb::BoundCastInfo cast{function, std::move(data)};
      cast.annotates_predicate = true;
      return cast;
    };
    if (TryGetMinMatchModifier(source) || TryGetMinMatchModifier(target)) {
      return annotation(ThrowingMinMatchCast,
                        std::make_unique<TSQueryCastData>(TSQueryParts{}));
    }
    if (HasScoreModifier(source) || HasScoreModifier(target)) {
      return annotation(ThrowingPredicateScoreCast);
    }
    if (HasTokenizerModifier(source) || HasTokenizerModifier(target)) {
      return duckdb::BoundCastInfo(ThrowingTokenizeCast);
    }
    if (HasSlopModifier(source) || HasSlopModifier(target)) {
      return duckdb::BoundCastInfo(ThrowingSlopCast);
    }
    return annotation(+[](duckdb::Vector&, duckdb::Vector&, duckdb::idx_t,
                          duckdb::CastParameters&) -> bool {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("::boost(K) used on a predicate the inverted index could not "
                "claim -- boost is only meaningful inside an inverted-index "
                "match. Move the boost into an `@@` match or remove it."));
    });
  };
  // Cost 50 mirrors VARCHAR -> TSQUERY_MODIFIER (above): keeps plain
  // BOOLEAN operands from sweeping into TSQUERY overloads when no
  // boost was actually requested.
  loader.AddCastFunction(duckdb::LogicalType::BOOLEAN,
                         MakeModifierTSQueryType(), boost_bool_cast_bind,
                         /*implicit_cast_cost=*/50);
  loader.AddCastFunction(MakeModifierTSQueryType(),
                         duckdb::LogicalType::BOOLEAN, boost_bool_cast_bind,
                         /*implicit_cast_cost=*/50);
}

void RegisterTSQueryCombineRule(duckdb::BuiltinFunctions& loader) {
  loader.AddCombineTypesRule(duckdb::CombineTypesRule{
    .matches =
      [](const duckdb::LogicalType& left, const duckdb::LogicalType& right) {
        const auto is_modifier = [](const duckdb::LogicalType& type) {
          return type.Oid() == irs::pg::kSdbTsqueryModifier;
        };
        const auto joins = [&](const duckdb::LogicalType& type) {
          return irs::pg::IsTsquery(type) ||
                 type.id() == duckdb::LogicalTypeId::VARCHAR ||
                 type.id() == duckdb::LogicalTypeId::STRING_LITERAL ||
                 type.id() == duckdb::LogicalTypeId::BLOB;
        };
        return (is_modifier(left) && joins(right)) ||
               (is_modifier(right) && joins(left));
      },
    .function =
      [](duckdb::LogicalTypeResolver&, const duckdb::LogicalType&,
         const duckdb::LogicalType&, duckdb::LogicalType& result) {
        result = MakeTSQueryType();
        return true;
      }});
}

void RegisterTSQueryListCast(duckdb::BuiltinFunctions& loader) {
  loader.AddCastFunction(
    duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
    duckdb::LogicalType::LIST(MakeTSQueryType()),
    +[](duckdb::BindCastInput& input, const duckdb::LogicalType& source,
        const duckdb::LogicalType& target) -> duckdb::BoundCastInfo {
      return duckdb::BoundCastInfo(
        duckdb::ListCast::ListToListCast,
        duckdb::ListBoundCastData::BindListToListCast(input, source, target),
        duckdb::ListBoundCastData::InitListLocalState);
    },
    /*implicit_cast_cost=*/0);
}

void RegisterTSQueryConstructors(duckdb::BuiltinFunctions& loader) {
  // ts_phrase(text [, gap, text, gap, text, ...]) -- tokenises each text
  // pattern via the ambient analyzer and chains them into one
  // irs::ByPhrase. Gap args are bare INTEGERs (exact gap N) or 2-element
  // INTEGER[] / arrays ([min, max] range). See FromPhrase for the full
  // grammar.
  // Each text-arg TSQ constructor accepts VARCHAR and BLOB.
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kTSQPhrase}};
    for (auto first_arg :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      auto fn = TSQConstructor(duckdb::Identifier{kTSQPhrase}, {first_arg});
      fn.GetSignature()
        .AddArgs("args", duckdb::LogicalType::ANY)
        .AddKwargs("kwargs", duckdb::LogicalType::ANY);
      set.AddFunction(std::move(fn));
    }
    loader.AddFunction(std::move(set));
  }

  // NGRAM(text [, threshold]) -- tokenises via ambient analyzer.
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kTSQNGram}};
    for (auto first_arg :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      set.AddFunction(TSQConstructor({first_arg}));
      set.AddFunction(TSQConstructor({first_arg, duckdb::LogicalType::DOUBLE}));
    }
    loader.AddFunction(std::move(set));
  }

  // ts_like(pattern) / PREFIX(text) -- raw, no tokenisation.
  for (auto name : {kTSQLike, kTSQPrefix}) {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{name}};
    for (auto first_arg :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      set.AddFunction(TSQConstructor({first_arg}));
    }
    loader.AddFunction(std::move(set));
  }

  // LESS / LESS_EQ / GREATER / GREATER_EQ -- single-bound range
  // constructors. Each takes one bound value (VARCHAR / numeric /
  // BOOLEAN). The filter builder dispatches per column type: VARCHAR
  // bounds tokenise through the ambient analyzer (single-token
  // requirement) and emit irs::ByRange; numeric bounds emit
  // irs::ByGranularRange; BOOLEAN bounds match the value slots they
  // admit. Bound vs column type mismatch is a bind-time
  // error. NULL bound is also a bind-time error -- use
  // RANGE(NULL, ..., ...) for unbounded semantics.
  //
  // SPECIAL_HANDLING is required so DuckDB doesn't constant-fold a
  // NULL bound to NULL before the filter builder sees it.
  for (auto name : {kTSQLess, kTSQLessEq, kTSQGreater, kTSQGreaterEq}) {
    auto fn =
      TSQConstructor(duckdb::Identifier{name}, {duckdb::LogicalType::ANY});
    fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
    loader.AddFunction(std::move(fn));
  }

  // REGEXP(pattern [, syntax]) -- raw regex match against indexed
  // terms. `syntax` is 'perl' (default) or 'posix'. No tokenisation;
  // the pattern is matched directly against terms in the field.
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kTSQRegexp}};
    for (auto first_arg :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      set.AddFunction(TSQConstructor({first_arg}));
      set.AddFunction(
        TSQConstructor({first_arg, duckdb::LogicalType::VARCHAR}));
    }
    loader.AddFunction(std::move(set));
  }

  // LEVENSHTEIN(term [, distance [, transpositions [, prefix]]]
  // [, transpositions := BOOLEAN] [, prefix := VARCHAR]
  // [, starts_with := BOOLEAN]) -- raw fuzzy match. The optional `prefix` is
  // a literal leading substring that must match exactly; only the suffix
  // after `prefix` participates in edit-distance computation. The 1-arg form
  // `ts_levenshtein('term')` picks the distance automatically from term
  // length.
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kTSQLevenshtein}};
    const auto add = [&](std::vector<duckdb::LogicalType> args) {
      auto fn = TSQConstructor(std::move(args));
      fn.GetSignature().AddKwargs("kwargs", duckdb::LogicalType::ANY);
      set.AddFunction(std::move(fn));
    };
    for (auto first_arg :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      add({first_arg});
      add({first_arg, duckdb::LogicalType::INTEGER});
      add({first_arg, duckdb::LogicalType::INTEGER,
           duckdb::LogicalType::BOOLEAN});
      add({first_arg, duckdb::LogicalType::INTEGER,
           duckdb::LogicalType::BOOLEAN, duckdb::LogicalType::VARCHAR});
    }
    loader.AddFunction(std::move(set));
  }

  // ANY_OF / ALL_OF -- list-form only (no variadic). Variadic forms
  // were dropped because a (TSQUERY[], INTEGER) overload absorbs them:
  // DuckDB's STRING_LITERAL cast resolver prefers STRING_LITERAL ->
  // INTEGER over STRING_LITERAL -> TSQUERY, making `ANY_OF('a', 'b')`
  // silently bind to (TSQUERY[], INTEGER) and crash at runtime. With
  // list-only call forms (`ANY_OF([...])`, `ANY_OF([...], N)`,
  // `ALL_OF([...])`), there's no ambiguity.
  //
  // Bare-string lists (`['a', 'b']`) are typed VARCHAR[] by the
  // binder; the registered VARCHAR[] -> TSQUERY[] list-cast (above)
  // lifts them to TSQUERY[] at cost 0 per element.
  //
  // Fixed-length ARRAY inputs (e.g. `CAST([...] AS VARCHAR[N])`,
  // `CAST(... AS TSQUERY[N])`) are accepted via parallel unsized-ARRAY
  // overloads. DuckDB matches an unsized ARRAY type against any
  // ARRAY(T, N), and the filter-builder dispatch handles ARRAY children
  // alongside LIST.
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kTSQAnyOf}};
    set.AddFunction(
      TSQConstructor({duckdb::LogicalType::LIST(MakeTSQueryType())}));
    set.AddFunction(
      TSQConstructor({duckdb::LogicalType::LIST(MakeTSQueryType()),
                      duckdb::LogicalType::INTEGER}));
    set.AddFunction(
      TSQConstructor({duckdb::LogicalType::LIST(duckdb::LogicalType::BLOB)}));
    set.AddFunction(
      TSQConstructor({duckdb::LogicalType::LIST(duckdb::LogicalType::BLOB),
                      duckdb::LogicalType::INTEGER}));
    set.AddFunction(TSQConstructor(
      {duckdb::LogicalType::ARRAY(MakeTSQueryType(), duckdb::optional_idx{})}));
    set.AddFunction(TSQConstructor(
      {duckdb::LogicalType::ARRAY(MakeTSQueryType(), duckdb::optional_idx{}),
       duckdb::LogicalType::INTEGER}));
    loader.AddFunction(std::move(set));
  }
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kTSQAllOf}};
    set.AddFunction(
      TSQConstructor({duckdb::LogicalType::LIST(MakeTSQueryType())}));
    set.AddFunction(
      TSQConstructor({duckdb::LogicalType::LIST(duckdb::LogicalType::BLOB)}));
    set.AddFunction(TSQConstructor(
      {duckdb::LogicalType::ARRAY(MakeTSQueryType(), duckdb::optional_idx{})}));
    loader.AddFunction(std::move(set));
  }

  // compound(must, must_not, should [, min_should_match]) -- ES-style
  // bool query. Each of the first three args is TSQUERY (single
  // clause), TSQUERY[] (multiple clauses), or NULL (no clauses).
  // Optional 4th INTEGER is min_should_match (default 1). 16 overloads
  // = 2 (3-arg / 4-arg) * 2^3 (TSQUERY vs TSQUERY[] per arg).
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kTSQCompound}};
    const std::array<duckdb::LogicalType, 2> opts{
      MakeTSQueryType(), duckdb::LogicalType::LIST(MakeTSQueryType())};
    auto register_one = [&](std::vector<duckdb::LogicalType> args) {
      auto fn = duckdb::ScalarFunction(std::move(args), MakeTSQueryType(),
                                       TSQueryStubFn);
      // Without SPECIAL_HANDLING, DuckDB folds any call with a NULL
      // arg to NULL at bind time; we'd never see the user's bucket
      // structure (e.g. `compound(list, NULL, NULL)` -> NULL).
      fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
      set.AddFunction(std::move(fn));
    };
    for (const auto& a : opts) {
      for (const auto& b : opts) {
        for (const auto& c : opts) {
          register_one({a, b, c});
          register_one({a, b, c, duckdb::LogicalType::INTEGER});
        }
      }
    }
    loader.AddFunction(std::move(set));
  }

  // TOKENIZE(text [, analyzer]). 1-arg uses ambient analyzer (same as
  // bare VARCHAR); 2-arg uses the named analyzer (equivalent to
  // text::tokenize(analyzer)).
  //
  // Array overloads TOKENIZE(text_array [, analyzer]) -> TSQUERY[]
  // produce a flattened token list -- each element is tokenised, and
  // every produced token becomes one TSQUERY leaf. Composes naturally
  // with ANY_OF / ALL_OF whose list-arg shapes accept TSQUERY[].
  //
  // Both LIST(VARCHAR) and unsized ARRAY(VARCHAR) input shapes are
  // registered; the filter-builder dispatch handles both.
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kTSQTokenize}};
    for (auto first_arg :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      set.AddFunction(TSQConstructor({first_arg}));
      set.AddFunction(
        TSQConstructor({first_arg, duckdb::LogicalType::VARCHAR}));
      set.AddFunction(duckdb::ScalarFunction(
        {duckdb::LogicalType::LIST(first_arg)},
        duckdb::LogicalType::LIST(MakeTSQueryType()), TSQueryStubFn));
      set.AddFunction(duckdb::ScalarFunction(
        {duckdb::LogicalType::LIST(first_arg), duckdb::LogicalType::VARCHAR},
        duckdb::LogicalType::LIST(MakeTSQueryType()), TSQueryStubFn));
      set.AddFunction(duckdb::ScalarFunction(
        {duckdb::LogicalType::ARRAY(first_arg, duckdb::optional_idx{})},
        duckdb::LogicalType::LIST(MakeTSQueryType()), TSQueryStubFn));
      set.AddFunction(duckdb::ScalarFunction(
        {duckdb::LogicalType::ARRAY(first_arg, duckdb::optional_idx{}),
         duckdb::LogicalType::VARCHAR},
        duckdb::LogicalType::LIST(MakeTSQueryType()), TSQueryStubFn));
    }
    loader.AddFunction(std::move(set));
  }

  // RANGE(min, max, min_incl, max_incl) -- TSQUERY range constructor.
  // Mirrors SQL BETWEEN with explicit inclusivity. The first two args
  // are constants of the same value class (text / numeric / boolean);
  // either may be NULL to indicate an unbounded side. Picks irs::ByRange
  // for VARCHAR + BOOLEAN columns and irs::ByGranularRange for numeric
  // columns at filter-build time. Bind-time uses LogicalType::ANY for
  // the value args so VARCHAR / numeric / BOOLEAN / NULL all resolve
  // without per-type overload bloat; the filter builder validates
  // value-type-vs-column-type and rejects mixes. SPECIAL_HANDLING is
  // required so DuckDB doesn't constant-fold the call to NULL when a
  // bound is NULL (NULL operands have meaning here -- "unbounded").
  {
    auto fn = TSQConstructor(
      duckdb::Identifier{kTSQBetween},
      {duckdb::LogicalType::ANY, duckdb::LogicalType::ANY,
       duckdb::LogicalType::BOOLEAN, duckdb::LogicalType::BOOLEAN});
    fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
    loader.AddFunction(std::move(fn));
  }
}

// PG-compat tsquery parser functions: to_tsquery, plainto_tsquery,
// phraseto_tsquery, websearch_to_tsquery, tsquery_phrase. All
// throwing stubs claimed by the filter builder at bind time.
void RegisterTSQueryParserFunctions(duckdb::BuiltinFunctions& loader) {
  // to_tsquery(VARCHAR) -> TSQUERY -- Lucene parser, wiring deferred.
  {
    auto fn = TSQConstructor(duckdb::Identifier{kToTsquery},
                             {duckdb::LogicalType::VARCHAR});
    loader.AddFunction(std::move(fn));
  }

  // plainto_tsquery / phraseto_tsquery / websearch_to_tsquery each take
  // one VARCHAR and produce a TSQUERY via their own semantics.
  for (auto name : {kPlainToTsquery, kPhraseToTsquery, kWebsearchToTsquery}) {
    auto fn =
      TSQConstructor(duckdb::Identifier{name}, {duckdb::LogicalType::VARCHAR});
    loader.AddFunction(std::move(fn));
  }

  // tsquery_phrase(q1, q2 [, distance]) -- function form of `##`.
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kTsqueryPhrase}};
    set.AddFunction(TSQConstructor({MakeTSQueryType(), MakeTSQueryType()}));
    set.AddFunction(TSQConstructor(
      {MakeTSQueryType(), MakeTSQueryType(), duckdb::LogicalType::INTEGER}));
    loader.AddFunction(std::move(set));
  }
}

std::unique_ptr<duckdb::FunctionData> BindBooleanOperand(
  duckdb::BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto& types = input.GetBoundFunction().GetArguments();
  for (duckdb::idx_t i = 0; i != arguments.size(); ++i) {
    if (types[i].id() == duckdb::LogicalTypeId::BOOLEAN) {
      arguments[i] = duckdb::BoundCastExpression::AddCastToType(
        input.GetClientContext(),
        duckdb::BoundCastExpression::AddCastToType(
          input.GetClientContext(), std::move(arguments[i]), types[i]),
        MakeTSQueryType());
      types[i] = MakeTSQueryType();
    }
  }
  return nullptr;
}

void RegisterTSQueryOperators(duckdb::BuiltinFunctions& loader) {
  for (auto name : {kTSQueryOr, kTSQueryAnd}) {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{name}};
    set.AddFunction(TSQConstructor({MakeTSQueryType(), MakeTSQueryType()}));
    for (auto text :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      set.AddFunction(TSQConstructor({MakeTSQueryType(), text}));
      set.AddFunction(TSQConstructor({text, MakeTSQueryType()}));
    }
    for (auto arguments :
         {std::vector<duckdb::LogicalType>{MakeTSQueryType(),
                                           duckdb::LogicalType::BOOLEAN},
          std::vector<duckdb::LogicalType>{duckdb::LogicalType::BOOLEAN,
                                           MakeTSQueryType()}}) {
      auto function = TSQConstructor(std::move(arguments));
      function.SetBindCallback(BindBooleanOperand);
      set.AddFunction(std::move(function));
    }
    loader.AddFunction(std::move(set));
  }

  {
    duckdb::ScalarFunction fn(duckdb::Identifier{kTSQueryNot},
                              {MakeTSQueryType()}, MakeTSQueryType(),
                              TSQueryStubFn);
    loader.AddFunction(std::move(fn));
  }

  loader.AddFunction(duckdb::ScalarFunction(
    duckdb::Identifier{kTSQueryBoost},
    {MakeTSQueryType(), duckdb::LogicalType::DOUBLE}, MakeTSQueryType(),
    TSQueryBoostFn, TSQueryBoostBind));

  // Phrase sequence `a ## b` (strictly adjacent), `a ## N ## b` (gap N),
  // `a ## [lo, hi] ## b` (interval).
  //
  // Overload set kept minimal to dodge two DuckDB binder quirks:
  //   1. STRING_LITERAL has special cast preferences (VARCHAR=1,
  //      numeric=19, other incl. aliased VARCHAR like TSQUERY=20).
  //      So `'a' ## 'b'` would prefer (TSQUERY, INTEGER) over
  //      (TSQUERY, TSQUERY) without explicit VARCHAR mirrors.
  //   2. (TSQUERY, INTEGER) ties with (VARCHAR, INTEGER) for bare-
  //      string LHS like `'a' ## 1` (V->T cost 0 vs V exact).
  //
  //   (TSQUERY, TSQUERY)        canonical adjacent form.
  //   (VARCHAR, VARCHAR)        bare-string adjacent (`'a' ## 'b'`).
  //                             Wins over (VARCHAR, INTEGER) which
  //                             would otherwise cast 'b' to INT.
  //   (VARCHAR, INTEGER)        gap. VARCHAR-LHS only avoids the
  //                             aforementioned (TSQUERY, INTEGER)
  //                             tie. Composite TSQUERY-LHS gap calls
  //                             reach via T->V cast (cost 5).
  //   (VARCHAR, INTEGER[])      interval-gap counterpart.
  //   (BLOB, VARCHAR), (BLOB, INTEGER), (BLOB, INTEGER[])
  //                             the same for a BYTEA LHS, which has no
  //                             implicit cast to VARCHAR.
  //
  // The walker treats VARCHAR-typed children identically to TSQUERY
  // ones (both unwrap via UnwrapTSQueryCast).
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kTSQueryPhraseSeq}};
    set.AddFunction(TSQConstructor({MakeTSQueryType(), MakeTSQueryType()}));
    for (auto text :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      set.AddFunction(TSQConstructor({text, duckdb::LogicalType::VARCHAR}));
      set.AddFunction(TSQConstructor({text, duckdb::LogicalType::INTEGER}));
      set.AddFunction(TSQConstructor(
        {text, duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER)}));
    }
    loader.AddFunction(std::move(set));
  }

  loader.AddFunction(
    duckdb::ScalarFunction(duckdb::Identifier{kTSQueryMatch},
                           {duckdb::LogicalType::ANY, MakeTSQueryType()},
                           duckdb::LogicalType::BOOLEAN, TSQueryStubFn));
}

// Stub registrations for sugar predicates -- the filter builder
// rewrites each `<name>(col, args...)` call to `col @@ ts_*(args...)`
// at bind time, so these never execute as scalar functions.
void RegisterPredicateFunctions(duckdb::BuiltinFunctions& loader) {
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kPhraseMatches}};
    for (auto text :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      duckdb::ScalarFunction fn({duckdb::LogicalType::ANY, text},
                                duckdb::LogicalType::BOOLEAN, SearchStubFn);
      fn.GetSignature()
        .AddArgs("args", duckdb::LogicalType::ANY)
        .AddKwargs("kwargs", duckdb::LogicalType::ANY);
      set.AddFunction(std::move(fn));
    }
    loader.AddFunction(std::move(set));
  }

  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kNGramMatches}};
    for (auto text :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      set.AddFunction(duckdb::ScalarFunction({duckdb::LogicalType::ANY, text},
                                             duckdb::LogicalType::BOOLEAN,
                                             SearchStubFn));
      set.AddFunction(duckdb::ScalarFunction(
        {duckdb::LogicalType::ANY, text, duckdb::LogicalType::DOUBLE},
        duckdb::LogicalType::BOOLEAN, SearchStubFn));
    }
    loader.AddFunction(std::move(set));
  }

  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kLevenshteinMatches}};
    const auto add = [&](std::vector<duckdb::LogicalType> args) {
      duckdb::ScalarFunction fn(std::move(args), duckdb::LogicalType::BOOLEAN,
                                SearchStubFn);
      fn.GetSignature().AddKwargs("kwargs", duckdb::LogicalType::ANY);
      set.AddFunction(std::move(fn));
    };
    for (auto text :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      add({duckdb::LogicalType::ANY, text, duckdb::LogicalType::INTEGER});
      add({duckdb::LogicalType::ANY, text, duckdb::LogicalType::INTEGER,
           duckdb::LogicalType::BOOLEAN});
      add({duckdb::LogicalType::ANY, text, duckdb::LogicalType::INTEGER,
           duckdb::LogicalType::BOOLEAN, duckdb::LogicalType::VARCHAR});
    }
    loader.AddFunction(std::move(set));
  }

  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kHasAllTokens}};
    for (auto text :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      set.AddFunction(duckdb::ScalarFunction(
        {duckdb::LogicalType::ANY, duckdb::LogicalType::LIST(text)},
        duckdb::LogicalType::BOOLEAN, SearchStubFn));
    }
    loader.AddFunction(std::move(set));
  }

  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{kHasAnyTokens}};
    for (auto text :
         {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BLOB}) {
      set.AddFunction(duckdb::ScalarFunction(
        {duckdb::LogicalType::ANY, duckdb::LogicalType::LIST(text)},
        duckdb::LogicalType::BOOLEAN, SearchStubFn));
      set.AddFunction(duckdb::ScalarFunction(
        {duckdb::LogicalType::ANY, duckdb::LogicalType::LIST(text),
         duckdb::LogicalType::INTEGER},
        duckdb::LogicalType::BOOLEAN, SearchStubFn));
      set.AddFunction(duckdb::ScalarFunction({duckdb::LogicalType::ANY, text},
                                             duckdb::LogicalType::BOOLEAN,
                                             SearchStubFn));
      set.AddFunction(duckdb::ScalarFunction(
        {duckdb::LogicalType::ANY, text, duckdb::LogicalType::INTEGER},
        duckdb::LogicalType::BOOLEAN, SearchStubFn));
    }
    loader.AddFunction(std::move(set));
  }
}

// All scorers share `name(BIGINT tableoid [, params...]) -> FLOAT`; the
// iresearch_plan rule claims each call at compile time and threads the
// scorer into bind_data -- the stub fires only if a call escapes the rule.

}  // namespace

const duckdb::LogicalType& MakeTSQueryType() {
  static const auto type =
    MakeTSQueryStructType(irs::pg::kTsquery, kTSQueryTypeName);
  return type;
}

void WriteTSQueryRow(duckdb::Vector& result, duckdb::idx_t row,
                     const TSQueryParts& parts) {
  TSQueryStructWriter{result}.Write(row, parts);
}

void RecordWrittenMinMatchBranches(duckdb::Expression& expr) {
  const auto* operand = SqlMinMatchOperand(expr);
  if (!operand) {
    return;
  }
  auto& cast = irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
  if (auto* branches =
        WrittenBranches(*duckdb::BoundCastExpression::ChildMutable(cast))) {
    branches->SetRewriteGuard(duckdb::RewriteGuard::FIXED_CHILDREN);
  }
  if (auto* data = MinMatchCastData(cast)) {
    data->written_branches =
      operand->GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_OR
        ? static_cast<uint32_t>(
            irs::utils::downCast<duckdb::BoundConjunctionExpression>(*operand)
              .GetChildren()
              .size())
        : 1;
  }
}

uint32_t WrittenMinMatchBranches(const duckdb::BoundFunctionExpression& cast) {
  const auto data =
    duckdb::BoundCastExpression::GetBoundCast(cast).GetCastData();
  return data ? irs::utils::downCast<TSQueryCastData>(*data).written_branches
              : 0;
}

void RegisterTSQueryFunctions(duckdb::BuiltinFunctions& loader) {
  RegisterTSQueryTypes(loader);
  RegisterTSQueryAliasCasts(loader);
  RegisterTSQueryBoolCasts(loader);
  RegisterTSQueryCombineRule(loader);
  RegisterTSQueryListCast(loader);
  RegisterTSQueryConstructors(loader);
  RegisterTSQueryParserFunctions(loader);
  RegisterTSQueryOperators(loader);
  RegisterPredicateFunctions(loader);
}

}  // namespace sdb::connector

void duckdb::FoldSearchConstants(
  duckdb::OptimizerPassInput& input,
  std::unique_ptr<duckdb::LogicalOperator>& plan) {
  sdb::connector::PrepareSearchRewrites(input, plan);
}
