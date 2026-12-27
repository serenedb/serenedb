////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "search_filter_builder.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <re2/regexp.h>

#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/analysis/token_type.hpp>
#include <iresearch/analysis/wildcard_tokenizer.hpp>
#include <iresearch/common/extension_type_info.hpp>
#include <iresearch/common/value_operations/value_operations.hpp>
#include <iresearch/function/cast/default_casts.hpp>
#include <iresearch/function/scalar/regexp.hpp>
#include <iresearch/index/iterators.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parser/query_parser.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/planner/expression/bound_between_expression.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/automaton_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/granular_range_filter.hpp>
#include <iresearch/search/filters/levenshtein_filter.hpp>
#include <iresearch/search/filters/ngram_similarity_filter.hpp>
#include <iresearch/search/filters/phrase_filter.hpp>
#include <iresearch/search/filters/prefix_filter.hpp>
#include <iresearch/search/filters/range_filter.hpp>
#include <iresearch/search/filters/regexp_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/filters/wildcard_filter.hpp>
#include <iresearch/search/filters/wildcard_ngram_filter.hpp>
#include <iresearch/search/queries/ngram_similarity_query.hpp>
#include <iresearch/search/queries/phrase_query.hpp>
#include <iresearch/search/scorers/constant_score.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <iresearch/search/scorers/unscored.hpp>
#include <iresearch/types.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/numeric_utils.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <iresearch/utils/wildcard_utils.hpp>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <vector>

#include "comparison_op.hpp"
#include "connector/common.hpp"
#include "connector/constraint_keys.hpp"
#include "connector/index_expression.hpp"
#include "connector/term_dict.hpp"
#include "functions/search.hpp"
#include "functions/string.hpp"
#include "functions/ts_common.hpp"
#include "functions/ts_query_codec.hpp"
#include "geo_filter_builder.hpp"
#include "inet_filter_builder.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "json_filter_builder.hpp"
#include "search/scorer_options.hpp"

namespace magic_enum {

template<>
[[maybe_unused]] constexpr customize::customize_t
customize::enum_name<sdb::connector::TSQueryOp>(
  sdb::connector::TSQueryOp value) noexcept {
  using enum sdb::connector::TSQueryOp;
  switch (value) {
    case Phrase:
      return sdb::connector::kTSQPhrase;
    case Like:
      return sdb::connector::kTSQLike;
    case Prefix:
      return sdb::connector::kTSQPrefix;
    case NGram:
      return sdb::connector::kTSQNGram;
    case Fuzzy:
      return sdb::connector::kTSQLevenshtein;
    case Any:
      return sdb::connector::kTSQAnyOf;
    case All:
      return sdb::connector::kTSQAllOf;
    case Between:
      return sdb::connector::kTSQBetween;
    case Regexp:
      return sdb::connector::kTSQRegexp;
    case Less:
      return sdb::connector::kTSQLess;
    case LessEq:
      return sdb::connector::kTSQLessEq;
    case Greater:
      return sdb::connector::kTSQGreater;
    case GreaterEq:
      return sdb::connector::kTSQGreaterEq;
    case Tokenize:
      return sdb::connector::kTSQTokenize;
    case PlainToTsquery:
      return sdb::connector::kPlainToTsquery;
    case PhraseToTsquery:
      return sdb::connector::kPhraseToTsquery;
    case WebsearchToTsquery:
      return sdb::connector::kWebsearchToTsquery;
    case TsqueryPhrase:
      return sdb::connector::kTsqueryPhrase;
    case Or:
      return sdb::connector::kTSQueryOr;
    case And:
      return sdb::connector::kTSQueryAnd;
    case Not:
      return sdb::connector::kTSQueryNot;
    case Boost:
      return sdb::connector::kTSQueryBoost;
    case PhraseSeq:
      return sdb::connector::kTSQueryPhraseSeq;
    case ToTSQuery:
      return sdb::connector::kToTsquery;
    case Compound:
      return sdb::connector::kTSQCompound;
    case Unknown:
    case Term:
      return invalid_tag;
  }
  return invalid_tag;
}

}  // namespace magic_enum
namespace sdb::connector {
namespace {

// Returns the raw byte content of a Value whose physical type is
// VARCHAR (covers both LogicalType::VARCHAR and LogicalType::BLOB) as
// an irs::bytes_view ready for term-dictionary use. Use this instead
// of GetValue<std::string>() at sites where the constant may arrive
// as BLOB: DuckDB's regex_range_filter optimizer rewrites
// regexp_full_match(col, pat) into
//   col >= BLOB_RAW(min) AND col <= BLOB_RAW(max)
// so the comparison constant against a VARCHAR column may be BLOB
// even though the column is VARCHAR. GetValue<std::string>() on a
// BLOB returns the textual display form (e.g. "\xF4\xBF\xBF\xC0" as
// 24 ASCII chars), which is wrong as a byte-wise term-dictionary
// bound. StringValue::Get returns the raw stored bytes for both
// types because they share PhysicalType::VARCHAR.
irs::bytes_view AsRawBytes(const duckdb::Value& value) {
  return irs::ViewCast<irs::byte_type>(
    std::string_view{duckdb::StringValue::Get(value)});
}

duckdb::Value CastConstant(const duckdb::Value& value,
                           const duckdb::LogicalType& type) {
  std::string error;
  auto cast = value.DefaultTryCastAs(type, &error);
  if (!cast) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG(error));
  }
  return std::move(*cast);
}

bool BoolConstant(const duckdb::Value& value) {
  if (value.type().id() != duckdb::LogicalTypeId::BOOLEAN) {
    return CastConstant(value, duckdb::LogicalType::BOOLEAN).GetValue<bool>();
  }
  return value.GetValue<bool>();
}

bool TryEncodeTerm(irs::DictLayout layout, const duckdb::LogicalType& type,
                   const duckdb::Value& value, irs::TermClause& out);

ComparisonOp GetComparisonOp(duckdb::ExpressionType type) {
  switch (type) {
    case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return ComparisonOp::Le;
    case duckdb::ExpressionType::COMPARE_LESSTHAN:
      return ComparisonOp::Lt;
    case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return ComparisonOp::Ge;
    case duckdb::ExpressionType::COMPARE_GREATERTHAN:
      return ComparisonOp::Gt;
    default:
      return ComparisonOp::None;
  }
}

template<typename... Args>
std::vector<std::unique_ptr<duckdb::Expression>> MakeChildren(
  Args&&... children) {
  std::vector<std::unique_ptr<duckdb::Expression>> v;
  v.reserve(sizeof...(children));
  (v.emplace_back(std::forward<Args>(children)), ...);
  return v;
}

const duckdb::Value* TryGetModifier(const duckdb::LogicalType& type,
                                    duckdb::LogicalTypeId modifier_type) {
  if (!irs::pg::IsTsquery(type) || !type.HasExtensionInfo()) {
    return nullptr;
  }
  const auto& mods = type.GetExtensionInfo()->modifiers;
  if (mods.empty() || mods[0].value.IsNull() ||
      mods[0].value.type().id() != modifier_type) {
    return nullptr;
  }
  return &mods[0].value;
}

}  // namespace

// Bind does NOT pre-resolve the tokenizer name to a live analyzer
// because the analyzer is stateful (one tokenization stream per use)
// and can't be shared across queries.
std::string_view TryGetTokenizerModifier(const duckdb::LogicalType& type) {
  const auto* mod = TryGetModifier(type, duckdb::LogicalTypeId::VARCHAR);
  if (!mod) {
    return {};
  }
  return duckdb::StringValue::Get(*mod);
}

// Boost and tokenizer modifiers are distinguished by value type
// (DOUBLE vs VARCHAR) so the two never alias each other.
std::optional<double> TryGetBoostModifier(const duckdb::LogicalType& type) {
  const auto* mod = TryGetModifier(type, duckdb::LogicalTypeId::DOUBLE);
  if (!mod) {
    return {};
  }
  return mod->GetValue<double>();
}

// Slop modifier is an INTEGER (stored as BIGINT by the bind callback),
// so it never aliases the DOUBLE boost or VARCHAR tokenizer modifier.
std::optional<TSQueryMerge> TryGetMergeModifier(
  const duckdb::LogicalType& type) {
  const auto* mod = TryGetModifier(type, duckdb::LogicalTypeId::UTINYINT);
  if (!mod) {
    return {};
  }
  return static_cast<TSQueryMerge>(mod->GetValue<uint8_t>());
}

std::optional<int64_t> TryGetSlopModifier(const duckdb::LogicalType& type) {
  const auto* mod = TryGetModifier(type, duckdb::LogicalTypeId::BIGINT);
  if (!mod) {
    return {};
  }
  return mod->GetValue<int64_t>();
}

std::optional<std::string> TryGetScoreModifier(
  const duckdb::LogicalType& type) {
  const auto* mod = TryGetModifier(type, duckdb::LogicalTypeId::BLOB);
  if (!mod) {
    return {};
  }
  return std::string{duckdb::StringValue::Get(*mod)};
}

std::optional<uint32_t> TryGetMinMatchModifier(
  const duckdb::LogicalType& type) {
  const auto* mod = TryGetModifier(type, duckdb::LogicalTypeId::UINTEGER);
  if (!mod) {
    return {};
  }
  return mod->GetValue<uint32_t>();
}

namespace {

bool IsComparisonExpr(const duckdb::Expression& expr) {
  return duckdb::BoundComparisonExpression::IsComparison(expr) &&
         GetComparisonOp(expr.GetExpressionType()) != ComparisonOp::None;
}

absl::Status RequireKeywordAnalyzed(const SearchColumnInfo& info,
                                    std::string_view hint) {
  if (info.logical_type.id() == duckdb::LogicalTypeId::VARCHAR &&
      info.tokenizer.analyzer->type() !=
        irs::Type<irs::KeywordTokenizer>::id()) {
    return absl::InvalidArgumentError(
      absl::StrCat("Field is not indexed by keyword analyzer. ", hint));
  }
  return absl::OkStatus();
}

absl::Status RequireLeafValues(const SearchColumnInfo& info) {
  if (irs::IsJson(info.layout) && info.logical_type.IsJSONType()) {
    return absl::InvalidArgumentError(
      "A JSON value compares as its JSON text, which the index doesn't keep");
  }
  return absl::OkStatus();
}

absl::Status RequireElementValue(const SearchColumnInfo& info,
                                 const duckdb::Value& value) {
  const auto id = value.type().id();
  if (irs::IsList(info.layout) && (id == duckdb::LogicalTypeId::LIST ||
                                   id == duckdb::LogicalTypeId::ARRAY)) {
    return absl::InvalidArgumentError(
      "A list compares as a whole, which the index doesn't keep");
  }
  return absl::OkStatus();
}

// Peels the TSQUERY_MODIFIER -> BOOLEAN coercion that the WhereBinder
// inserts when a `(predicate)::boost(K)` cast appears at the WHERE
// root. Returns the inner cast (whose return_type carries the boost
// modifier) so the SQL-surface peel can read the factor. If `expr`
// isn't that exact shape, returns `expr` unchanged.
const duckdb::Expression& UnwrapBoostBoolCoercion(
  const duckdb::Expression& expr) {
  if (!duckdb::BoundCastExpression::IsCast(expr)) {
    return expr;
  }
  const auto& cast =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
  if (cast.GetReturnType().id() != duckdb::LogicalTypeId::BOOLEAN) {
    return expr;
  }
  const auto& child = duckdb::BoundCastExpression::Child(cast);
  if (!HasGroupModifier(child.GetReturnType()) &&
      !TryGetMinMatchModifier(child.GetReturnType())) {
    return expr;
  }
  return child;
}

absl::Status FromExpression(BoolTarget filter, const FilterContext& ctx,
                            const duckdb::Expression& expr);
void FromTSQueryMatch(BoolTarget filter, const FilterContext& ctx,
                      const duckdb::Expression& lhs,
                      const duckdb::Expression& rhs);
void RejectSlopOnNonPhrase(const FilterContext& ctx);

}  // namespace

bool HasGroupModifier(const duckdb::LogicalType& type) {
  return TryGetBoostModifier(type) || TryGetScoreModifier(type) ||
         TryGetMergeModifier(type);
}

const duckdb::Expression& PeelGroupModifiers(const duckdb::Expression& expr) {
  const auto* cur = &UnwrapBoostBoolCoercion(expr);
  while (duckdb::BoundCastExpression::IsCast(*cur) &&
         HasGroupModifier(cur->GetReturnType())) {
    cur = &UnwrapBoostBoolCoercion(duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*cur)));
  }
  return *cur;
}

NullMarker NullMarkerOf(const SearchColumnInfo& info) {
  if (!info.path.empty()) {
    const bool list = irs::IsList(info.layout);
    const bool json_null = info.json_null || !info.logical_type.IsJSONType();
    return {
      .field = {.id = info.field_id,
                .path = info.path.substr(0, info.null_path)},
      .layout = irs::DictLayout::Json,
      .json_null = list ? info.json_null : json_null,
      .absent = info.null_path != 0,
      .elements = list && json_null ? info.path : irs::bstring{},
    };
  }
  return {
    .field = FieldOf(info),
    .layout = info.layout,
    .json_null = irs::IsJson(info.layout) && !info.logical_type.IsJSONType(),
  };
}

duckdb::LogicalType FieldInput(const SearchColumnInfo& info) {
  const auto& pool = info.tokenizer.analyzer.get_deleter().pool;
  return duckdb::LogicalType{
    pool ? pool->Config().input
         : irs::analysis::ElementType(info.logical_type).id()};
}

bool TermsAreBytes(const SearchColumnInfo& info) {
  const auto& pool = info.tokenizer.analyzer.get_deleter().pool;
  return (pool ? irs::analysis::PatternTermTypeOf(pool->Config())
               : irs::analysis::ElementType(info.logical_type).id()) ==
         duckdb::LogicalTypeId::BLOB;
}

void AddNullMarkers(BoolTarget parent, const NullMarker& marker) {
  const auto add = [&](irs::DictMember member) {
    AddTerm(parent, marker.field, {.layout = marker.layout, .member = member},
            irs::kSlotTerm, irs::kNoBoost, &irs::ForceConstScore());
  };
  if (!marker.absent) {
    add(irs::DictMember::Nulls);
  } else if (parent.occur == irs::Occur::MustNot) {
    AddTerm({parent.node, irs::Occur::Must}, marker.field,
            irs::JsonLayout::kPresent, irs::kSlotTerm, irs::kNoBoost,
            &irs::Unscored::Instance());
  } else {
    const auto absent = AddGroup(parent, irs::Occur::Must);
    AddFilter<irs::All>(absent).SetScorer(&irs::ForceConstScore());
    AddTerm(Negate(absent), marker.field, irs::JsonLayout::kPresent,
            irs::kSlotTerm);
  }
  if (irs::IsList(marker.layout)) {
    add(irs::DictMember::NullElements);
  }
  if (marker.json_null) {
    add(irs::DictMember::JsonNulls);
  }
  if (!marker.elements.empty()) {
    AddTerm(parent, {.id = marker.field.id, .path = marker.elements},
            irs::JsonListLayout::kJsonNulls, irs::kSlotTerm, irs::kNoBoost,
            &irs::ForceConstScore());
  }
}

void AddBools(BoolTarget parent, const SearchColumnInfo& info,
              bool accept_false, bool accept_true, irs::score_t boost) {
  const auto* scorer = LeafScorer(info);
  if (!accept_false && !accept_true) {
    AddFilter<irs::Empty>(parent);
    return;
  }
  if (accept_false != accept_true) {
    AddTerm(parent, FieldOf(info), irs::BoolsOf(info.layout, accept_true),
            irs::kSlotTerm, boost, scorer);
    return;
  }
  auto& node = AddFilter<irs::BooleanFilter>(parent);
  const BoolTarget either{&node, irs::Occur::Should};
  for (const bool value : {false, true}) {
    AddTerm(either, FieldOf(info), irs::BoolsOf(info.layout, value),
            irs::kSlotTerm, irs::kNoBoost, scorer);
  }
  SetMinMatch(node, 1);
  node.SetBoost(boost);
}

irs::BooleanFilter& AddTermSet(BoolTarget parent, const irs::FieldRef& field,
                               irs::DictRef dict, std::span<irs::bstring> terms,
                               size_t min_match) {
  auto& node = AddFilter<irs::BooleanFilter>(parent);
  absl::c_sort(terms);
  terms = terms.subspan(
    0, static_cast<size_t>(std::unique(terms.begin(), terms.end()) -
                           terms.begin()));
  const bool all = min_match >= terms.size();
  const auto occur = all ? irs::Occur::Must : irs::Occur::Should;
  for (auto& term : terms) {
    node.Add(
      irs::TermClause{.field = field, .dict = dict, .term = std::move(term)},
      occur);
  }
  if (!all) {
    SetMinMatch(node, min_match);
  }
  return node;
}

void ThrowNegatedTryCast() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("negations are not supported in @@ conditions on a TRY_CAST, "
            "which is NULL where it fails"),
    ERR_HINT("Cast the value instead, as in (doc -> 'key')::DOUBLE: a value of "
             "another kind then matches the negation."));
}

namespace {

std::unique_ptr<duckdb::Expression> NegatedComparison(
  const duckdb::Expression& cmp) {
  auto negated = cmp.Copy();
  duckdb::BoundComparisonExpression::SetType(
    irs::utils::downCast<duckdb::BoundFunctionExpression>(*negated),
    duckdb::NegateComparisonExpression(cmp.GetExpressionType()));
  return negated;
}

void CollectNullableMarkers(const FilterContext& ctx,
                            const duckdb::Expression& expr,
                            std::vector<NullMarker>& markers) {
  const auto* info = FindIndexedExpressionInfo(ctx, expr);
  if (!info && ctx.expr_getter &&
      duckdb::BoundComparisonExpression::IsComparison(expr)) {
    info = FindIndexedExpressionInfo(ctx, *NegatedComparison(expr));
  }
  if (info) {
    if (info->nullable) {
      markers.push_back(NullMarkerOf(*info));
    }
    return;
  }
  if (SearchColumnInfo text; FoldJsonText(ctx.column_getter, expr, text)) {
    markers.push_back(NullMarkerOf(text));
    return;
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) {
      CollectNullableMarkers(ctx, child, markers);
    });
}

void UniqueMarkers(std::vector<NullMarker>& markers) {
  absl::c_sort(markers);
  markers.erase(std::ranges::unique(markers).begin(), markers.end());
}

irs::analysis::TokenizerPool::Lease ResolveTokenizerOrThrow(
  const FilterContext& ctx, std::string_view name,
  const SearchColumnInfo& column_info) {
  auto wrapper = AcquireTokenizer(ctx.client_context, ctx.scope, name,
                                  FieldInput(column_info));
  if (!wrapper) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("::tokenize('", name, "'): tokenizer not found in catalog"),
      ERR_HINT("Create it via CREATE TEXT SEARCH DICTIONARY "
               "or use 'keyword' for raw bytes."));
  }
  return wrapper;
}

template<typename Pred>
bool AnyExprNode(const duckdb::Expression& expr, const Pred& pred) {
  if (pred(expr)) {
    return true;
  }
  bool found = false;
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) {
      found = found || AnyExprNode(child, pred);
    });
  return found;
}

bool IsNullConstant(const duckdb::Expression& expr) {
  return expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONSTANT &&
         irs::utils::downCast<duckdb::BoundConstantExpression>(expr)
           .GetValue()
           .IsNull();
}

bool ContainsNullConstant(const duckdb::Expression& expr) {
  return AnyExprNode(expr, IsNullConstant);
}

}  // namespace

bool IsIndexOnlyPredicateName(std::string_view name) {
  return name == "@@" || name == kPhraseMatches || name == kNGramMatches ||
         name == kLevenshteinMatches || name == kHasAllTokens ||
         name == kHasAnyTokens;
}

bool ContainsIndexOnlyPredicate(const duckdb::Expression& expr) {
  return AnyExprNode(expr, [](const duckdb::Expression& node) {
    return node.GetExpressionClass() ==
             duckdb::ExpressionClass::BOUND_FUNCTION &&
           IsIndexOnlyPredicateName(
             irs::utils::downCast<duckdb::BoundFunctionExpression>(node)
               .Function()
               .GetName()
               .GetIdentifierName());
  });
}

// Term-surface comparison shapes: comparisons plus the scalar pattern
// functions, excluding the index-only match sugar.
bool IsStrictComparisonShape(const duckdb::Expression& expr) {
  switch (expr.GetExpressionType()) {
    case duckdb::ExpressionType::COMPARE_EQUAL:
    case duckdb::ExpressionType::COMPARE_NOTEQUAL:
    case duckdb::ExpressionType::COMPARE_LESSTHAN:
    case duckdb::ExpressionType::COMPARE_GREATERTHAN:
    case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
    case duckdb::ExpressionType::COMPARE_BETWEEN:
    case duckdb::ExpressionType::COMPARE_IN:
    case duckdb::ExpressionType::COMPARE_NOT_IN:
      return true;
    default:
      break;
  }
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    const auto& name =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(expr)
        .Function()
        .GetName()
        .GetIdentifierName();
    return name == "~~" || name == "prefix" || name == "starts_with" ||
           name == "^@";
  }
  return false;
}

const SearchColumnInfo* FindColumnRefInfo(
  const FilterContext& ctx, const duckdb::BoundColumnRefExpression& ref);

const SearchColumnInfo* FindKeyColumnInfo(const FilterContext& ctx,
                                          const duckdb::Expression& expr);

const SearchColumnInfo* FindSearchedColumnInfo(
  const FilterContext& ctx, const duckdb::BoundColumnRefExpression& ref);

namespace {

absl::Status FailuresUnknown() {
  return absl::UnimplementedError(
    "a TRY_CAST is NULL where it fails, which the index doesn't keep");
}

bool IsTryCast(const duckdb::Expression& expr) {
  return duckdb::BoundCastExpression::IsCast(expr) &&
         duckdb::BoundCastExpression::IsTryCast(
           irs::utils::downCast<duckdb::BoundFunctionExpression>(expr));
}

bool ReachesUnknownNulls(const FilterContext& ctx,
                         const duckdb::Expression& expr) {
  if (const auto* info = FindKeyColumnInfo(ctx, expr)) {
    return info->nullable;
  }
  if (IsTryCast(expr)) {
    if (const auto* info = FindIndexedExpressionInfo(ctx, expr);
        info && info->try_cast) {
      return true;
    }
  }
  bool reaches = false;
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) {
      reaches = reaches || ReachesUnknownNulls(ctx, child);
    });
  return reaches;
}

bool ComparesGeoDistance(const duckdb::Expression& expr) {
  bool found = false;
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) {
      found = found || TryGetGeoDistanceCall(child);
    });
  return found;
}

bool ContainsGeoDistance(const duckdb::Expression& expr) {
  return TryGetGeoDistanceCall(expr) ||
         duckdb::ExpressionIterator::AnyChild(
           expr, [](const duckdb::Expression& child) {
             return ContainsGeoDistance(child);
           });
}

// UNKNOWN exactly on NULL operands; false for shapes whose null behavior
// is not provably strict.
bool IsStrictPredicate(const duckdb::Expression& expr) {
  const auto& peeled = PeelGroupModifiers(expr);
  if (IsStrictComparisonShape(peeled)) {
    return !ComparesGeoDistance(peeled);
  }
  if (peeled.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    return IsIndexOnlyPredicateName(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled)
        .Function()
        .GetName()
        .GetIdentifierName());
  }
  return false;
}

bool IsNullTest(const duckdb::Expression& expr) {
  const auto type = expr.GetExpressionType();
  return type == duckdb::ExpressionType::OPERATOR_IS_NULL ||
         type == duckdb::ExpressionType::OPERATOR_IS_NOT_NULL;
}

bool IsStrictDisjunct(const duckdb::Expression& expr) {
  const auto& peeled = PeelGroupModifiers(expr);
  if (peeled.GetExpressionType() != duckdb::ExpressionType::CONJUNCTION_OR) {
    return IsStrictPredicate(peeled);
  }
  return absl::c_all_of(
    irs::utils::downCast<duckdb::BoundConjunctionExpression>(peeled)
      .GetChildren(),
    [](const auto& child) { return IsStrictDisjunct(*child); });
}

[[noreturn]] void ThrowMinMatchWithoutOr() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("::min_match(K) applies to an OR of predicates"),
    ERR_HINT("Write it on an OR group, e.g. (a @@ 'x' OR b @@ 'y' OR c @@ "
             "'z')::min_match(2). To count the words or alternatives of one "
             "@@ match, put it on the query: col @@ 'x y z'::min_match(2)."));
}

void RejectRewrittenMinMatch(const duckdb::BoundFunctionExpression& cast,
                             size_t seen) {
  const auto written = WrittenMinMatchBranches(cast);
  if (written == 1) {
    ThrowMinMatchWithoutOr();
  }
  if (written && written != seen) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("::min_match(K): the OR was rewritten before the index claimed "
              "it (",
              written, " branches written, ", seen, " seen)"));
  }
}

void CheckMinMatchGroup(const duckdb::BoundFunctionExpression& cast,
                        uint32_t min_match, size_t branches) {
  RejectRewrittenMinMatch(cast, branches);
  if (min_match > branches) {
    ThrowMinMatchAboveBranches(
      min_match, branches,
      "K must be between 1 and the number of OR branches. A branch of several "
      "predicates is grouped with its own ::min_match(1).");
  }
}

[[noreturn]] void ThrowUnclaimedModifier(std::string_view modifier,
                                         const absl::Status& status,
                                         std::string_view hint) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG(modifier,
                          " used on a predicate the inverted index could not "
                          "claim: ",
                          status.message()),
                  ERR_HINT(hint));
}

constexpr std::string_view kMinMatchUnclaimedHint =
  "min_match counts the branches of an OR the inverted index answers; every "
  "branch has to be an index predicate.";

struct StrictMinMatchGroup {
  const duckdb::BoundFunctionExpression* cast = nullptr;
  const duckdb::BoundConjunctionExpression* branches = nullptr;
  uint32_t min_match = 0;
};

std::optional<StrictMinMatchGroup> AsStrictMinMatchGroup(
  const duckdb::Expression& expr) {
  const auto& peeled = PeelGroupModifiers(expr);
  if (!duckdb::BoundCastExpression::IsCast(peeled)) {
    return std::nullopt;
  }
  const auto min_match = TryGetMinMatchModifier(peeled.GetReturnType());
  if (!min_match) {
    return std::nullopt;
  }
  const auto& cast =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled);
  const auto& operand =
    PeelGroupModifiers(duckdb::BoundCastExpression::Child(cast));
  if (operand.GetExpressionType() != duckdb::ExpressionType::CONJUNCTION_OR) {
    return std::nullopt;
  }
  const auto& branches =
    irs::utils::downCast<duckdb::BoundConjunctionExpression>(operand);
  if (!absl::c_all_of(branches.GetChildren(), [](const auto& branch) {
        return IsStrictPredicate(*branch);
      })) {
    return std::nullopt;
  }
  return StrictMinMatchGroup{
    .cast = &cast, .branches = &branches, .min_match = *min_match};
}

absl::Status FromNullAwareMinMatchGroup(BoolTarget parent,
                                        const FilterContext& ctx,
                                        const StrictMinMatchGroup& group) {
  const auto& branches = group.branches->GetChildren();
  CheckMinMatchGroup(*group.cast, group.min_match, branches.size());
  const auto node = AddGroup(parent, irs::Occur::Should);
  for (const auto& branch : branches) {
    const auto alternative = AddGroup(node, irs::Occur::Should);
    if (auto s = FromExpression(alternative, ctx, *branch); !s.ok()) {
      ThrowUnclaimedModifier("::min_match", s, kMinMatchUnclaimedHint);
    }
    std::vector<NullMarker> markers;
    CollectNullableMarkers(ctx, *branch, markers);
    UniqueMarkers(markers);
    for (const auto& marker : markers) {
      AddNullMarkers(alternative, marker);
    }
    SetMinMatch(*alternative.node, 1);
  }
  SetMinMatch(*node.node, group.min_match);
  return absl::OkStatus();
}

bool CanBuildTrueOrUnknown(const duckdb::Expression& expr) {
  if (ContainsGeoDistance(expr)) {
    return true;
  }
  if (expr.GetExpressionType() == duckdb::ExpressionType::OPERATOR_NOT) {
    return IsStrictDisjunct(
      *irs::utils::downCast<duckdb::BoundOperatorExpression>(expr)
         .GetChildren()[0]);
  }
  return IsStrictDisjunct(expr) || IsNullTest(expr);
}

absl::Status FromNotFalse(BoolTarget group, const FilterContext& ctx,
                          const duckdb::Expression& expr) {
  const auto target =
    group.occur == irs::Occur::Must ? group : AddGroup(group, irs::Occur::Must);
  auto false_rows = ctx;
  false_rows.negated = true;
  return FromExpression({target.node, irs::Occur::MustNot}, false_rows, expr);
}

absl::Status FromTrueOrUnknown(BoolTarget group, const FilterContext& ctx,
                               const duckdb::Expression& expr) {
  if (expr.GetExpressionType() == duckdb::ExpressionType::OPERATOR_NOT) {
    return FromExpression(
      {group.node, irs::Occur::MustNot}, ctx,
      *irs::utils::downCast<duckdb::BoundOperatorExpression>(expr)
         .GetChildren()[0]);
  }
  std::vector<NullMarker> markers;
  if (!IsNullTest(expr)) {
    CollectNullableMarkers(ctx, expr, markers);
  }
  if (markers.empty()) {
    return FromExpression(group, ctx, expr);
  }
  UniqueMarkers(markers);
  const auto either = AddGroup(group, irs::Occur::Should);
  if (auto s = FromExpression(either, ctx, expr); !s.ok()) {
    return s;
  }
  for (const auto& marker : markers) {
    AddNullMarkers(either, marker);
  }
  SetMinMatch(*either.node, 1);
  return absl::OkStatus();
}

absl::Status MakeGroup(BoolTarget parent, const FilterContext& ctx,
                       const duckdb::BoundConjunctionExpression& conj,
                       bool is_and) {
  auto sub_ctx = ctx;
  sub_ctx.boost = irs::kNoBoost;
  std::vector<NullMarker> markers;
  // A conjunction fills `Must`, a disjunction `Should` -- and a disjunction
  // is closed with its threshold once it holds the clauses it counts.
  const auto open = [](BoolTarget into, bool is_union) {
    return AddGroup(into, is_union ? irs::Occur::Should : irs::Occur::Must);
  };
  BoolTarget group;
  BoolTarget excluded;
  bool group_is_union = !is_and;
  bool null_aware_groups = false;
  bool true_or_unknown = false;
  bool excludes = false;
  const auto split = [&] {
    group_is_union = is_and;
    group = open(parent, group_is_union);
    group.node->SetMergeType(irs::ScoreMergeType::Max);
  };
  if (ctx.negated && absl::c_all_of(conj.GetChildren(), [](const auto& child) {
        SDB_ASSERT(child);
        return IsComparisonExpr(*child) || IsNullConstant(*child);
      })) {
    // De Morgan's law: if we negate a group of comparisons, comparisons
    // consume negation by inversion so we can reduce NOT filters.
    split();
  } else if (ctx.negated) {
    if (absl::c_any_of(conj.GetChildren(), [&](const auto& child) {
          return ReachesUnknownNulls(ctx, *child);
        })) {
      return absl::UnimplementedError(
        "a negated group would admit rows where a key lookup or a TRY_CAST is "
        "NULL");
    }
    if (absl::c_any_of(conj.GetChildren(), [](const auto& child) {
          return ContainsNullConstant(*child);
        })) {
      return absl::InvalidArgumentError(
        "negated group with NULL literals can be UNKNOWN on non-NULL rows");
    }
    null_aware_groups = !is_and;
    for (const auto& child : conj.GetChildren()) {
      if (null_aware_groups && AsStrictMinMatchGroup(*child)) {
        continue;
      }
      CollectNullableMarkers(ctx, *child, markers);
    }
    UniqueMarkers(markers);
    const bool has_nullable_group =
      null_aware_groups &&
      absl::c_any_of(conj.GetChildren(), [&](const auto& child) {
        const auto group = AsStrictMinMatchGroup(*child);
        if (!group) {
          return false;
        }
        std::vector<NullMarker> group_markers;
        CollectNullableMarkers(ctx, *child, group_markers);
        return !group_markers.empty();
      });
    const bool whole =
      (markers.empty() && !has_nullable_group) ||
      (!is_and && absl::c_all_of(conj.GetChildren(), [](const auto& child) {
        return IsStrictDisjunct(*child) || AsStrictMinMatchGroup(*child) ||
               ContainsGeoDistance(*child);
      }));
    true_or_unknown = !whole && is_and &&
                      absl::c_all_of(conj.GetChildren(), [](const auto& child) {
                        return CanBuildTrueOrUnknown(*child);
                      });
    if (whole || true_or_unknown) {
      excluded = Negate(parent);
      group = open(excluded, group_is_union);
      excludes = true;
      sub_ctx.negated = false;
      if (true_or_unknown) {
        markers.clear();
      }
    } else if (!is_and && parent.occur == irs::Occur::Must &&
               ctx.boost == irs::kNoBoost) {
      for (const auto& child : conj.GetChildren()) {
        if (auto s = FromExpression(parent, sub_ctx, *child); !s.ok()) {
          return s;
        }
      }
      return absl::OkStatus();
    } else {
      markers.clear();
      null_aware_groups = false;
      split();
    }
  } else {
    group = open(parent, group_is_union);
    sub_ctx.negated = false;
  }
  group.node->SetBoost(ctx.boost);
  for (const auto& child : conj.GetChildren()) {
    if (null_aware_groups) {
      if (const auto min_match_group = AsStrictMinMatchGroup(*child)) {
        if (auto s =
              FromNullAwareMinMatchGroup(group, sub_ctx, *min_match_group);
            !s.ok()) {
          return s;
        }
        continue;
      }
    }
    if (excludes && ContainsGeoDistance(*child)) {
      if (auto s = FromNotFalse(group, sub_ctx, *child); !s.ok()) {
        return s;
      }
      continue;
    }
    if (true_or_unknown) {
      if (auto s = FromTrueOrUnknown(group, sub_ctx, *child); !s.ok()) {
        return s;
      }
      continue;
    }
    if (auto s = FromExpression(group, sub_ctx, *child); !s.ok()) {
      return s;
    }
  }
  for (const auto& marker : markers) {
    AddNullMarkers(marker.absent ? excluded : group, marker);
  }
  if (group_is_union) {
    SetMinMatch(*group.node, 1);
  }
  return absl::OkStatus();
}

absl::Status FromIsNull(BoolTarget filter, const FilterContext& ctx,
                        const duckdb::BoundOperatorExpression& op_expr) {
  SDB_ASSERT(op_expr.GetChildren().size() == 1);
  const auto& operand = *op_expr.GetChildren()[0];
  const auto* column_info = FindColumnInfoForExpr(ctx, operand);
  SearchColumnInfo text;
  if (!column_info && FoldJsonPath(ctx.column_getter, operand, text)) {
    column_info = &text;
  }
  if (!column_info) {
    return absl::InvalidArgumentError(
      "IS NULL input is not a reference to an indexed column");
  }
  if (column_info->try_cast) {
    return FailuresUnknown();
  }
  if (!column_info->nullable) {
    return absl::InvalidArgumentError(
      "IS NULL over a column that has no NULL rows in the index");
  }
  auto marker = NullMarkerOf(*column_info);
  marker.elements.clear();
  if (!marker.absent && (!marker.json_null || irs::IsList(marker.layout))) {
    AddTerm(ctx.negated ? Negate(filter) : filter, marker.field,
            {.layout = marker.layout, .member = irs::DictMember::Nulls},
            irs::kSlotTerm, ctx.boost, &irs::ForceConstScore());
    return absl::OkStatus();
  }
  if (ctx.negated) {
    AddNullMarkers(Negate(filter), marker);
    return absl::OkStatus();
  }
  const auto either = AddGroup(filter, irs::Occur::Should);
  AddNullMarkers(either, marker);
  SetMinMatch(*either.node, 1);
  either.node->SetBoost(ctx.boost);
  return absl::OkStatus();
}

bool LooksUpKey(const SearchColumnInfo& info) {
  return info.key_field != irs::field_limits::invalid();
}

absl::Status FromKeyLookup(BoolTarget filter, const FilterContext& ctx,
                           const SearchColumnInfo& info,
                           std::span<const duckdb::Value* const> values,
                           bool negated) {
  if (negated && info.nullable) {
    return absl::UnimplementedError(
      "a negated key lookup would admit the column's NULL rows");
  }
  if (!duckdb::StringType::GetCollation(info.logical_type).empty()) {
    return absl::UnimplementedError(
      "a key lookup on a collated column compares the collation's form");
  }
  std::vector<irs::bstring> terms;
  terms.reserve(values.size());
  for (const auto* value : values) {
    if (value->type() != info.logical_type) {
      return absl::UnimplementedError("the value's type is not the key's");
    }
    const auto key = EncodeKeyValue(*value);
    terms.emplace_back(irs::ViewCast<irs::byte_type>(std::string_view{key}));
  }
  auto& node = AddTermSet(negated ? NegateScoped(filter, info) : filter,
                          {.id = info.key_field}, kConstraintKeyDict, terms,
                          /*min_match=*/1);
  node.SetBoost(ctx.boost);
  node.SetScorer(LeafScorer(info));
  return absl::OkStatus();
}

template<bool GenericVersion>
absl::Status FromBinaryEq(BoolTarget filter, const FilterContext& ctx,
                          const duckdb::Expression& left_expr,
                          const duckdb::Expression& right_expr,
                          bool not_equal) {
  // ST_Distance_Centroid(field, centroid) = / != distance  --  rewrite to
  // range.
  if constexpr (GenericVersion) {
    if (const auto* geo_call = TryGetGeoDistanceCall(left_expr)) {
      FilterContext geo_ctx = ctx;
      geo_ctx.negated = (ctx.negated != not_equal);
      FromGeoDistanceBinaryEq(filter, geo_ctx, *geo_call, right_expr);
      return absl::OkStatus();
    }
  }
  if (const auto inet = ResolveInetOperands(ctx, left_expr, right_expr)) {
    return FromInetEquality(filter, ctx, *inet, not_equal);
  }

  const auto* column_info = FindColumnInfoForExpr(ctx, left_expr);
  if (!column_info) {
    column_info = FindKeyColumnInfo(ctx, left_expr);
  }
  const auto* const_val = TryGetConstant(right_expr);
  if (SearchColumnInfo text; !column_info && const_val &&
                             FoldJsonText(ctx.column_getter, left_expr, text)) {
    return FromJsonText(filter, ctx, text, {&const_val, 1},
                        ctx.negated != not_equal);
  }

  if (!column_info || !const_val) {
    return absl::InvalidArgumentError(
      "Expected indexed column reference on the left and constant on "
      "the right");
  }
  if (auto s = RequireLeafValues(*column_info); !s.ok()) {
    return s;
  }

  if (const_val->IsNull()) {
    // foo == NULL is always false and foo != NULL is false too.
    AddFilter<irs::Empty>(filter);
    return absl::OkStatus();
  }
  if (auto s = RequireElementValue(*column_info, *const_val); !s.ok()) {
    return s;
  }
  if (LooksUpKey(*column_info)) {
    return FromKeyLookup(filter, ctx, *column_info, {&const_val, 1},
                         ctx.negated != not_equal);
  }
  if constexpr (GenericVersion) {
    if (auto s =
          RequireKeywordAnalyzed(*column_info,
                                 "Use `col @@ 'value'` (tokenised) or `col @@ "
                                 "'value'::tokenize('keyword')` (raw).");
        !s.ok()) {
      return s;
    }
  }

  const bool negated = ctx.negated != not_equal;
  if (negated && column_info->try_cast) {
    return FailuresUnknown();
  }
  const auto exact = ExactColumnValue(column_info->logical_type, *const_val);
  if (!exact) {
    AddFilter<irs::Empty>(negated ? NegateScoped(filter, *column_info)
                                  : filter);
    return absl::OkStatus();
  }
  irs::TermClause clause{.scorer = LeafScorer(*column_info),
                         .boost = ctx.boost};
  if (auto s = SetupTermClause(clause, *column_info, *exact); !s.ok()) {
    return s;
  }
  const auto target = negated ? NegateScoped(filter, *column_info) : filter;
  target.Add(std::move(clause));
  return absl::OkStatus();
}

template<bool GenericVersion>
absl::Status FromComparison(BoolTarget filter, const FilterContext& ctx,
                            const duckdb::Expression& field_expr,
                            const duckdb::Expression& value_expr,
                            ComparisonOp op) {
  if (const auto inet = ResolveInetOperands(ctx, field_expr, value_expr)) {
    return FromInetComparison(filter, ctx, *inet, op);
  }
  if (ctx.negated) {
    op = InvertComparisonOp(op);
  }

  // ST_Distance_Centroid(field, centroid) </<=/>/>= distance  --  rewrite to
  // range. We've already absorbed `ctx.negated` into `op` via
  // InvertComparisonOp above, so clear it before recursing -- otherwise the
  // geo filter would Negate the range that is itself already inverted.
  if constexpr (GenericVersion) {
    if (const auto* geo_call = TryGetGeoDistanceCall(field_expr)) {
      FilterContext geo_ctx = ctx;
      geo_ctx.negated = false;
      FromGeoDistanceComparison(filter, geo_ctx, *geo_call, value_expr, op);
      return absl::OkStatus();
    }
  }

  const auto* column_info = FindColumnInfoForExpr(ctx, field_expr);
  const auto* const_val = TryGetConstant(value_expr);

  if (!column_info || !const_val) {
    return absl::InvalidArgumentError(
      "Expected indexed column reference and constant for comparison");
  }
  if (auto s = RequireLeafValues(*column_info); !s.ok()) {
    return s;
  }

  if (const_val->IsNull()) {
    AddFilter<irs::Empty>(filter);
    return absl::OkStatus();
  }
  if (auto s = RequireElementValue(*column_info, *const_val); !s.ok()) {
    return s;
  }
  if constexpr (GenericVersion) {
    if (auto s = RequireKeywordAnalyzed(
          *column_info,
          "Range predicates (<, <=, >, >=, BETWEEN) require an "
          "keyword-analyzed column. Use `col @@ ts_lt('value')` / `LESS_EQ` "
          "/ `GREATER` / `GREATER_EQ` / `ts_between(min, max, ...)` "
          "(tokenised through the column's analyzer) instead.");
        !s.ok()) {
      return s;
    }
  }

  auto type_id = column_info->logical_type.id();

  auto setup_base_filter = [&](auto& range_filter) -> decltype(auto) {
    SetField(range_filter, *column_info, ValuesOf(*column_info, type_id));
    range_filter.SetBoost(ctx.boost);
    SetLeafScorer(range_filter, *column_info);
    switch (op) {
      case ComparisonOp::Lt:
        range_filter.mutable_options()->range.max_type =
          irs::BoundType::Exclusive;
        return (range_filter.mutable_options()->range.max);
      case ComparisonOp::Le:
        range_filter.mutable_options()->range.max_type =
          irs::BoundType::Inclusive;
        return (range_filter.mutable_options()->range.max);
      case ComparisonOp::Gt:
        range_filter.mutable_options()->range.min_type =
          irs::BoundType::Exclusive;
        return (range_filter.mutable_options()->range.min);
      case ComparisonOp::Ge:
        range_filter.mutable_options()->range.min_type =
          irs::BoundType::Inclusive;
        return (range_filter.mutable_options()->range.min);
      default:
        SDB_ASSERT(false, "Not all comparison operations implemented");
    }
    SDB_UNREACHABLE();
  };

  if (!term_dict::IsIndexable(type_id)) {
    return absl::UnimplementedError(absl::StrCat(
      "Unsupported type id ", static_cast<int>(type_id), " for filter"));
  }

  if (type_id == duckdb::LogicalTypeId::VARCHAR) {
    auto& range_filter = AddFilter<irs::ByRange>(filter);
    setup_base_filter(range_filter).assign(AsRawBytes(*const_val));
  } else if (type_id == duckdb::LogicalTypeId::BOOLEAN) {
    const bool value = BoolConstant(*const_val);
    switch (op) {
      case ComparisonOp::Lt:
        AddBools(filter, *column_info, value, false, ctx.boost);
        break;
      case ComparisonOp::Le:
        AddBools(filter, *column_info, true, value, ctx.boost);
        break;
      case ComparisonOp::Gt:
        AddBools(filter, *column_info, false, !value, ctx.boost);
        break;
      case ComparisonOp::Ge:
        AddBools(filter, *column_info, !value, true, ctx.boost);
        break;
      default:
        SDB_UNREACHABLE();
    }
  } else if (term_dict::IsNumeric(type_id)) {
    const bool upper = op == ComparisonOp::Lt || op == ComparisonOp::Le;
    const bool strict = op == ComparisonOp::Lt || op == ComparisonOp::Gt;
    AddNumericRange(filter, ctx, *column_info, upper ? nullptr : const_val,
                    strict, upper ? const_val : nullptr, strict);
  } else {
    return absl::UnimplementedError(absl::StrCat(
      "Unsupported type for range comparison: ", static_cast<int>(type_id)));
  }
  return absl::OkStatus();
}

absl::Status FromBetween(BoolTarget filter, const FilterContext& ctx,
                         const duckdb::BoundFunctionExpression& between) {
  // Decompose BETWEEN into conjunction of two range comparisons.
  // BETWEEN a AND b  =>  field >= a (or >) AND field <= b (or <)
  // NOT BETWEEN       =>  field < a (or <=) OR field > b (or >=)
  const auto& between_input = duckdb::BoundBetweenExpression::Input(between);
  const auto& between_lower =
    duckdb::BoundBetweenExpression::LowerBound(between);
  const auto& between_upper =
    duckdb::BoundBetweenExpression::UpperBound(between);
  const bool lower_inclusive =
    duckdb::BoundBetweenExpression::LowerInclusive(between);
  const bool upper_inclusive =
    duckdb::BoundBetweenExpression::UpperInclusive(between);
  if (!ctx.negated) {
    if (const auto* column = FindInetColumn(ctx, between_input)) {
      return FromInetBetween(filter, ctx, *column, between);
    }
  }
  const auto* lower_val = TryGetConstant(between_lower);
  const auto* upper_val = TryGetConstant(between_upper);
  if (!lower_val || !upper_val) {
    return absl::InvalidArgumentError("BETWEEN bounds must be constants");
  }

  const auto lower =
    ctx.negated ? (lower_inclusive ? ComparisonOp::Lt : ComparisonOp::Le)
                : (lower_inclusive ? ComparisonOp::Ge : ComparisonOp::Gt);
  const auto upper =
    ctx.negated ? (upper_inclusive ? ComparisonOp::Gt : ComparisonOp::Ge)
                : (upper_inclusive ? ComparisonOp::Le : ComparisonOp::Lt);

  FilterContext sub_ctx = ctx;
  sub_ctx.negated = false;
  sub_ctx.boost = irs::kNoBoost;

  const auto group =
    AddGroup(filter, ctx.negated ? irs::Occur::Should : irs::Occur::Must);
  group.node->SetBoost(ctx.boost);

  if (auto s = FromComparison<true>(group, sub_ctx, between_input,
                                    between_lower, lower);
      !s.ok()) {
    return s;
  }
  if (auto s = FromComparison<true>(group, sub_ctx, between_input,
                                    between_upper, upper);
      !s.ok()) {
    return s;
  }
  if (ctx.negated) {
    SetMinMatch(*group.node, 1);
  }
  return absl::OkStatus();
}

bool ReadConstants(std::span<const std::unique_ptr<duckdb::Expression>> exprs,
                   std::vector<const duckdb::Value*>& values) {
  values.reserve(exprs.size());
  for (const auto& expr : exprs) {
    const auto* value = TryGetConstant(*expr);
    if (!value) {
      return false;
    }
    values.push_back(value);
  }
  return true;
}

template<bool GenericVersion>
absl::Status FromIn(BoolTarget filter, const FilterContext& ctx,
                    const duckdb::BoundOperatorExpression& op_expr) {
  SDB_ASSERT(op_expr.GetChildren().size() >= 2);
  if (const auto* column = FindInetColumn(ctx, *op_expr.GetChildren()[0])) {
    return FromInetIn(filter, ctx, *column, op_expr);
  }

  const auto* column_info =
    FindColumnInfoForExpr(ctx, *op_expr.GetChildren()[0]);
  if (!column_info) {
    column_info = FindKeyColumnInfo(ctx, *op_expr.GetChildren()[0]);
  }
  std::vector<const duckdb::Value*> values;
  const bool constants =
    ReadConstants(std::span{op_expr.GetChildren()}.subspan(1), values);
  if (SearchColumnInfo text;
      !column_info && constants &&
      FoldJsonText(ctx.column_getter, *op_expr.GetChildren()[0], text)) {
    return FromJsonText(filter, ctx, text, values, ctx.negated);
  }
  if (!column_info) {
    return absl::InvalidArgumentError(
      "IN input is not a reference to an indexed column");
  }
  if (auto s = RequireLeafValues(*column_info); !s.ok()) {
    return s;
  }
  if (ctx.negated && column_info->try_cast) {
    return FailuresUnknown();
  }

  if constexpr (GenericVersion) {
    if (auto s = LooksUpKey(*column_info)
                   ? absl::OkStatus()
                   : RequireKeywordAnalyzed(
                       *column_info,
                       "Use `col @@ ts_any('a', 'b', ...)` (tokenised) or `col "
                       "@@ ts_any('a'::tokenize('keyword'), ...)` (raw).");
        !s.ok()) {
      return s;
    }
  }

  // NULL elements never satisfy the IN, but they keep NOT IN from ever
  // being TRUE (the conjunct `x != NULL` is UNKNOWN), so under negation
  // they force the empty result.
  if (!constants) {
    return absl::InvalidArgumentError(
      "Failed to evaluate IN value as constant");
  }
  const bool has_null = std::erase_if(values, [](const duckdb::Value* value) {
                          return value->IsNull();
                        }) != 0;
  for (const auto* value : values) {
    if (auto s = RequireElementValue(*column_info, *value); !s.ok()) {
      return s;
    }
  }

  if ((ctx.negated && has_null) || values.empty()) {
    AddFilter<irs::Empty>(filter);
    return absl::OkStatus();
  }

  if (LooksUpKey(*column_info)) {
    return FromKeyLookup(filter, ctx, *column_info, values, ctx.negated);
  }

  auto type_id = column_info->logical_type.id();
  if (!term_dict::IsIndexable(type_id)) {
    return absl::UnimplementedError(absl::StrCat(
      "Unsupported type id ", static_cast<int>(type_id), " for filter"));
  }

  const auto target = MaybeNegated(filter, ctx, *column_info);
  if (type_id == duckdb::LogicalTypeId::BOOLEAN) {
    std::array<bool, 2> seen{};
    for (const auto* value : values) {
      seen[BoolConstant(*value)] = true;
    }
    auto& node = AddFilter<irs::BooleanFilter>(target);
    for (const bool value : {false, true}) {
      if (seen[value]) {
        node.Add(
          irs::TermClause{.field = FieldOf(*column_info),
                          .dict = irs::BoolsOf(column_info->layout, value)},
          irs::Occur::Should);
      }
    }
    SetMinMatch(node, 1);
    node.SetBoost(ctx.boost);
    node.SetScorer(LeafScorer(*column_info));
    return absl::OkStatus();
  }
  std::vector<irs::bstring> terms;
  terms.reserve(values.size());
  irs::TermClause clause;
  for (const auto* value : values) {
    const auto exact = ExactColumnValue(column_info->logical_type, *value);
    if (!exact) {
      continue;
    }
    if (!TryEncodeTerm(column_info->layout, column_info->logical_type, *exact,
                       clause)) {
      return absl::UnimplementedError(absl::StrCat(
        "Unsupported type for IN filter: ", static_cast<int>(type_id)));
    }
    terms.push_back(std::move(clause.term));
  }
  if (terms.empty()) {
    AddFilter<irs::Empty>(target);
    return absl::OkStatus();
  }
  auto& node = AddTermSet(target, FieldOf(*column_info),
                          ValuesOf(*column_info, type_id), terms,
                          /*min_match=*/1);
  node.SetBoost(ctx.boost);
  node.SetScorer(LeafScorer(*column_info));
  return absl::OkStatus();
}

std::unique_ptr<duckdb::BoundFunctionExpression> MakeTSQueryCall(
  std::string_view ts_name, duckdb::LogicalType return_type,
  std::vector<std::unique_ptr<duckdb::Expression>> children) {
  duckdb::ScalarFunction fn(duckdb::Identifier{ts_name}, {}, return_type,
                            nullptr);
  duckdb::BoundScalarFunction bound_fn(fn);
  bound_fn.SetName(duckdb::Identifier{ts_name});
  return std::make_unique<duckdb::BoundFunctionExpression>(
    std::move(bound_fn), std::move(children), nullptr);
}

std::unique_ptr<duckdb::BoundFunctionExpression> MakeTSQueryCall(
  std::string_view ts_name,
  std::vector<std::unique_ptr<duckdb::Expression>> children) {
  return MakeTSQueryCall(ts_name, MakeTSQueryType(), std::move(children));
}

std::unique_ptr<duckdb::BoundFunctionExpression> MakeTSQueryTokenizeList(
  std::unique_ptr<duckdb::Expression> list) {
  return MakeTSQueryCall(kTSQTokenize,
                         duckdb::LogicalType::LIST(MakeTSQueryType()),
                         MakeChildren(std::move(list)));
}

template<const std::string_view& Name>
std::unique_ptr<duckdb::Expression> BuildPassthrough(
  std::vector<std::unique_ptr<duckdb::Expression>>&& args,
  const std::vector<duckdb::Identifier>& names) {
  auto call = MakeTSQueryCall(Name, std::move(args));
  call->FunctionMutable().SetNamedArguments(
    call->GetChildren().size() - names.size(), names);
  return call;
}

std::unique_ptr<duckdb::Expression> BuildAllTokens(
  std::vector<std::unique_ptr<duckdb::Expression>>&& args,
  const std::vector<duckdb::Identifier>&) {
  return MakeTSQueryCall(
    kTSQAllOf, MakeChildren(MakeTSQueryTokenizeList(std::move(args.at(0)))));
}

std::unique_ptr<duckdb::Expression> WrapTextAsConstantList(
  std::unique_ptr<duckdb::Expression> text) {
  const auto* val = TryGetConstant(*text);
  if (!val || val->IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(kHasAnyTokens,
              "(col, text, min_match) requires a constant non-NULL text"),
      ERR_HINT("Pass a literal string or a list-form: ", kHasAnyTokens,
               "(col, ['text'], n)."));
  }
  std::vector<duckdb::Value> elems;
  elems.emplace_back(*val);
  return std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value::LIST(val->type(), std::move(elems)));
}

std::unique_ptr<duckdb::Expression> BuildAnyToken(
  std::vector<std::unique_ptr<duckdb::Expression>>&& args,
  const std::vector<duckdb::Identifier>&) {
  const auto type = args.at(0)->GetReturnType().id();
  const bool is_text = type == duckdb::LogicalTypeId::VARCHAR ||
                       type == duckdb::LogicalTypeId::BLOB;
  const bool has_min_match = args.size() >= 2;

  if (!is_text) {
    auto tokenize = MakeTSQueryTokenizeList(std::move(args[0]));
    return MakeTSQueryCall(
      kTSQAnyOf, has_min_match
                   ? MakeChildren(std::move(tokenize), std::move(args[1]))
                   : MakeChildren(std::move(tokenize)));
  }
  if (!has_min_match) {
    return std::move(args[0]);
  }
  auto list = WrapTextAsConstantList(std::move(args[0]));
  auto tokenize = MakeTSQueryTokenizeList(std::move(list));
  return MakeTSQueryCall(kTSQAnyOf,
                         MakeChildren(std::move(tokenize), std::move(args[1])));
}

using PredicateInnerBuilder = std::unique_ptr<duckdb::Expression> (*)(
  std::vector<std::unique_ptr<duckdb::Expression>>&& args,
  const std::vector<duckdb::Identifier>& names);

const irs::containers::FlatHashMap<std::string_view, PredicateInnerBuilder>
  kSugarBuilders = {
    {kPhraseMatches, BuildPassthrough<kTSQPhrase>},
    {kNGramMatches, BuildPassthrough<kTSQNGram>},
    {kLevenshteinMatches, BuildPassthrough<kTSQLevenshtein>},
    {kHasAllTokens, BuildAllTokens},
    {kHasAnyTokens, BuildAnyToken},
};

absl::Status FromPredicate(BoolTarget filter, const FilterContext& ctx,
                           PredicateInnerBuilder build_inner,
                           const duckdb::BoundFunctionExpression& func) {
  SDB_ASSERT(!func.GetChildren().empty());

  auto tail = func.GetChildren() | std::views::drop(1) |
              std::views::transform([](const auto& e) { return e->Copy(); }) |
              std::ranges::to<std::vector>();
  auto inner =
    build_inner(std::move(tail), func.Function().GetNamedArguments());
  FromTSQueryMatch(filter, ctx, *func.GetChildren()[0], *inner);
  return absl::OkStatus();
}

using StringBuiltinBuilder =
  std::unique_ptr<duckdb::BoundFunctionExpression> (*)(
    std::string_view literal);

std::unique_ptr<duckdb::BoundFunctionExpression> BuildTSStartsWith(
  std::string_view literal) {
  return MakeTSQueryCall(
    kTSQPrefix, MakeChildren(std::make_unique<duckdb::BoundConstantExpression>(
                  duckdb::Value(literal))));
}

void AppendEscapedLikePattern(std::string_view s, std::string& out) {
  irs::containers::ReserveMore(out, s.size());
  for (char c : s) {
    if (c == '\\' || c == '%' || c == '_') {
      out.push_back('\\');
    }
    out.push_back(c);
  }
}

std::unique_ptr<duckdb::BoundFunctionExpression> BuildTSContainsLike(
  std::string_view literal) {
  std::string pattern;
  pattern.reserve(literal.size() * 2 + 2);
  pattern.push_back('%');
  AppendEscapedLikePattern(literal, pattern);
  pattern.push_back('%');
  return MakeTSQueryCall(
    kTSQLike, MakeChildren(std::make_unique<duckdb::BoundConstantExpression>(
                duckdb::Value(std::move(pattern)))));
}

std::unique_ptr<duckdb::BoundFunctionExpression> BuildTSEndsWithLike(
  std::string_view literal) {
  std::string pattern;
  pattern.reserve(literal.size() * 2 + 1);
  pattern.push_back('%');
  AppendEscapedLikePattern(literal, pattern);
  return MakeTSQueryCall(
    kTSQLike, MakeChildren(std::make_unique<duckdb::BoundConstantExpression>(
                duckdb::Value(std::move(pattern)))));
}

std::unique_ptr<duckdb::BoundFunctionExpression> BuildTSStartsWithLike(
  std::string_view literal) {
  std::string pattern;
  pattern.reserve(literal.size() * 2 + 1);
  AppendEscapedLikePattern(literal, pattern);
  pattern.push_back('%');
  return MakeTSQueryCall(
    kTSQLike, MakeChildren(std::make_unique<duckdb::BoundConstantExpression>(
                duckdb::Value(std::move(pattern)))));
}

std::unique_ptr<duckdb::BoundFunctionExpression> BuildTSILike(
  std::string_view literal) {
  return MakeTSQueryCall(
    kTSQRegexp, MakeChildren(std::make_unique<duckdb::BoundConstantExpression>(
                  duckdb::Value(irs::LikeRegexp(literal, true)))));
}

bool AnchoredAtText(re2::Regexp* re, bool start) {
  while (re->op() == re2::kRegexpCapture || re->op() == re2::kRegexpConcat) {
    re =
      re->sub()[start || re->op() == re2::kRegexpCapture ? 0 : re->nsub() - 1];
  }
  return re->op() == (start ? re2::kRegexpBeginText : re2::kRegexpEndText);
}

re2::Regexp* ParseRegexp(std::string_view pattern, re2::RegexpStatus& status) {
  return re2::Regexp::Parse(pattern, re2::Regexp::LikePerl, &status);
}

std::string TSRegexpPattern(std::string_view literal) {
  re2::RegexpStatus status;
  auto* re = ParseRegexp(literal, status);
  if (!re) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_REGULAR_EXPRESSION),
                    ERR_MSG("invalid regular expression: ", status.Text()));
  }
  const bool at_start = AnchoredAtText(re, true);
  const bool at_end = AnchoredAtText(re, false);
  re->Decref();
  if (at_start && at_end) {
    return std::string{literal};
  }
  const std::string_view head = at_start ? "(?:" : "(?s:.*)(?:";
  const std::string_view tail = at_end ? ")" : ")(?s:.*)";
  auto pattern = absl::StrCat(head, literal, tail);
  if (literal.contains("\\Q")) {
    re = ParseRegexp(pattern, status);
    if (!re) {
      return absl::StrCat(head, literal, "\\E", tail);
    }
    re->Decref();
  }
  return pattern;
}

std::unique_ptr<duckdb::BoundFunctionExpression> BuildTSRegexp(
  std::string_view literal) {
  return MakeTSQueryCall(
    kTSQRegexp, MakeChildren(std::make_unique<duckdb::BoundConstantExpression>(
                  duckdb::Value(TSRegexpPattern(literal)))));
}

std::unique_ptr<duckdb::BoundFunctionExpression> BuildTSFullRegexp(
  std::string_view literal) {
  return MakeTSQueryCall(
    kTSQRegexp, MakeChildren(std::make_unique<duckdb::BoundConstantExpression>(
                  duckdb::Value(literal))));
}

std::unique_ptr<duckdb::BoundFunctionExpression> BuildTSLike(
  std::string_view literal) {
  return MakeTSQueryCall(
    kTSQLike, MakeChildren(std::make_unique<duckdb::BoundConstantExpression>(
                duckdb::Value(literal))));
}

enum class PatternKind : uint8_t {
  Unanchored,
  Prefix,
  Like,
};

struct StringBuiltin {
  StringBuiltinBuilder keyword;
  StringBuiltinBuilder wildcard;
  PatternKind kind = PatternKind::Unanchored;
};

const irs::containers::FlatHashMap<std::string_view, StringBuiltin>
  kBuiltinBuilder = {
    {"contains", {&BuildTSContainsLike, &BuildTSContainsLike}},
    {"^@", {&BuildTSStartsWith, &BuildTSStartsWithLike, PatternKind::Prefix}},
    {"starts_with",
     {&BuildTSStartsWith, &BuildTSStartsWithLike, PatternKind::Prefix}},
    {"prefix",
     {&BuildTSStartsWith, &BuildTSStartsWithLike, PatternKind::Prefix}},
    {"suffix", {&BuildTSEndsWithLike, &BuildTSEndsWithLike}},
    {"ends_with", {&BuildTSEndsWithLike, &BuildTSEndsWithLike}},
    {"regexp_matches", {&BuildTSRegexp, &BuildTSRegexp}},
    {"regexp_like", {&BuildTSRegexp, &BuildTSRegexp}},
    {"regexp_full_match", {&BuildTSFullRegexp, &BuildTSFullRegexp}},
    {"~~", {&BuildTSLike, &BuildTSLike, PatternKind::Like}},
    {"~~*", {&BuildTSILike, &BuildTSILike, PatternKind::Like}},
};

const irs::containers::FlatHashMap<std::string_view, std::string_view>
  kNegatedPatternFunction = {
    {"!~~", "~~"},
    {"!~~*", "~~*"},
    {"not_like_escape", "like_escape"},
    {"not_ilike_escape", "ilike_escape"},
};

struct StringPattern {
  const StringBuiltin* builtin = nullptr;
  const duckdb::Expression* input = nullptr;
  std::string_view name;
  std::string text;
  bool negated = false;
};

absl::Status ReadStringPattern(const duckdb::BoundFunctionExpression& func,
                               StringPattern& out) {
  std::string_view name = func.Function().GetName().GetIdentifierName();
  std::span args = func.GetChildren();
  if (const auto negated = kNegatedPatternFunction.find(name);
      negated != kNegatedPatternFunction.end()) {
    name = negated->second;
    out.negated = true;
  }

  std::string_view escape = "\\";
  if (name == "like_escape" || name == "ilike_escape") {
    SDB_ASSERT(args.size() == 3);
    const auto* escape_val = TryGetConstant(*args[2]);
    if (!escape_val || escape_val->IsNull() ||
        escape_val->type().id() != duckdb::LogicalTypeId::VARCHAR) {
      return absl::InvalidArgumentError(
        "LIKE ESCAPE must be a non-null VARCHAR constant");
    }
    const std::string_view escape_str = duckdb::StringValue::Get(*escape_val);
    if (escape_str.size() != 1) {
      return absl::InvalidArgumentError(
        "LIKE ESCAPE must be a single character");
    }
    escape = escape_str;
    args = args.subspan(0, 2);
    name = name == "like_escape" ? "~~" : "~~*";
  }

  bool case_insensitive = false;
  if (args.size() == 3 &&
      (name == "regexp_matches" || name == "regexp_full_match")) {
    const auto& options =
      irs::utils::downCast<duckdb::RegexpBaseBindData>(*func.BindInfo())
        .options;
    if (options.literal() || options.dot_nl()) {
      return absl::UnimplementedError(
        absl::StrCat(name, ": only the case options are indexed"));
    }
    case_insensitive = !options.case_sensitive();
    args = args.subspan(0, 2);
  }

  const auto builtin = kBuiltinBuilder.find(name);
  if (args.size() != 2 || builtin == kBuiltinBuilder.end()) {
    return absl::OkStatus();
  }
  if (args[0]->GetReturnType().id() != duckdb::LogicalTypeId::VARCHAR) {
    return absl::UnimplementedError(
      absl::StrCat(func.Function().GetName().GetIdentifierName(),
                   ": VARCHAR overload only -- declined for ",
                   args[0]->GetReturnType().ToString()));
  }
  const auto* pattern_val = TryGetConstant(*args[1]);
  if (!pattern_val || pattern_val->IsNull() ||
      pattern_val->type().id() != duckdb::LogicalTypeId::VARCHAR) {
    return absl::InvalidArgumentError(
      absl::StrCat(name, " must be a non-null VARCHAR constant"));
  }
  out.text = duckdb::StringValue::Get(*pattern_val);
  if (builtin->second.kind == PatternKind::Like) {
    out.text = LikeEscapePattern(out.text, escape);
    if (LikePatternEndsWithEscape(out.text)) {
      return absl::InvalidArgumentError(
        "LIKE pattern must not end with escape character");
    }
  }
  if (case_insensitive) {
    out.text.insert(0, "(?i)");
  }
  out.builtin = &builtin->second;
  out.input = args[0].get();
  out.name = builtin->first;
  return absl::OkStatus();
}

std::string LiteralPrefix(const StringPattern& pattern) {
  switch (pattern.builtin->kind) {
    case PatternKind::Unanchored:
      return {};
    case PatternKind::Prefix:
      return pattern.text;
    case PatternKind::Like:
      break;
  }
  std::string prefix;
  for (auto it = pattern.text.begin();
       it != pattern.text.end() && *it != irs::WildcardMatch::kAnyStr &&
       *it != irs::WildcardMatch::kAnyChr;
       ++it) {
    if (*it == irs::WildcardMatch::kEscape) {
      ++it;
    }
    prefix.push_back(*it);
  }
  return prefix;
}

absl::Status FromStringPattern(BoolTarget filter, const FilterContext& ctx,
                               const SearchColumnInfo& column_info,
                               const StringPattern& pattern) {
  if (auto s = RequireLeafValues(column_info); !s.ok()) {
    return s;
  }
  auto& analyzer = *column_info.tokenizer.analyzer;
  StringBuiltinBuilder builder = nullptr;
  if (analyzer.type() == irs::Type<irs::KeywordTokenizer>::id()) {
    builder = pattern.builtin->keyword;
  } else if (column_info.path.empty() &&
             analyzer.type() ==
               irs::Type<irs::analysis::WildcardTokenizer>::id() &&
             irs::utils::downCast<irs::analysis::WildcardTokenizer>(analyzer)
               .KeepsWholeValues()) {
    builder = pattern.builtin->wildcard;
  }
  if (!builder) {
    return absl::InvalidArgumentError(
      absl::StrCat(pattern.name, ": column analyzer not supported"));
  }
  auto pattern_ctx = ctx.WithTokenizer(analyzer);
  pattern_ctx.negated = ctx.negated != pattern.negated;
  BuildTSQuery(filter, pattern_ctx, column_info, *builder(pattern.text));
  return absl::OkStatus();
}

absl::Status FromFunctionExpression(
  BoolTarget filter, const FilterContext& ctx,
  const duckdb::BoundFunctionExpression& func) {
  const std::string_view name = func.Function().GetName().GetIdentifierName();

  if (name == kTSQueryMatch) {
    // Anything that fails inside `@@` would otherwise fall through to
    // the runtime stub and surface the generic "TSQUERY expression
    // evaluated outside @@" error -- losing the specific cause. Throw
    // at this boundary so users see the actual reason + a hint.
    const auto& args = func.GetChildren();
    SDB_ASSERT(args.size() == 2);
    FromTSQueryMatch(filter, ctx.WithCall(func), *args[0], *args[1]);
    return absl::OkStatus();
  }
  if (TryDispatchGeoFunction(filter, ctx, func)) {
    return absl::OkStatus();
  }
  if (const auto inet = ResolveInetNetworkOp(ctx, func)) {
    return FromInetNetworkOp(filter, ctx, *inet);
  }

  StringPattern pattern;
  if (auto s = ReadStringPattern(func, pattern); !s.ok()) {
    return s;
  }
  if (pattern.builtin) {
    if (const auto* column_info = FindColumnInfoForExpr(ctx, *pattern.input)) {
      return FromStringPattern(filter, ctx, *column_info, pattern);
    }
    SearchColumnInfo text;
    if (!FoldJsonText(ctx.column_getter, *pattern.input, text)) {
      return absl::InvalidArgumentError(absl::StrCat(
        pattern.name, ": first arg is not a reference to an indexed column"));
    }
    if (!OnlyStringsStartWith(LiteralPrefix(pattern))) {
      return TextNotKept();
    }
    return FromStringPattern(filter, ctx, text, pattern);
  }

  if (auto sugar = kSugarBuilders.find(name); sugar != kSugarBuilders.end()) {
    return FromPredicate(filter, ctx, sugar->second, func);
  }

  return absl::UnimplementedError(absl::StrCat("Unsupported function: ", name));
}

const duckdb::BoundFunctionExpression* AsTSQueryOr(
  const duckdb::Expression& expr) {
  const auto& unwrapped = UnwrapTSQueryCast(expr);
  if (unwrapped.GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  const auto& func =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(unwrapped);
  if (!irs::pg::IsTsquery(func.GetReturnType()) ||
      ClassifyTSQueryFunction(func.Function().GetName().GetIdentifierName()) !=
        TSQueryOp::Or) {
    return nullptr;
  }
  return &func;
}

std::unique_ptr<duckdb::Expression> TryParseFoldedOrChain(
  duckdb::ClientContext& context, const duckdb::Expression& expr) {
  const auto& unwrapped = UnwrapTSQueryCast(expr);
  if (unwrapped.GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_CONSTANT) {
    return nullptr;
  }
  const auto parts = TryGetTSQueryParts(
    irs::utils::downCast<duckdb::BoundConstantExpression>(unwrapped)
      .GetValue());
  if (!parts || HasModifiers(*parts)) {
    return nullptr;
  }
  auto structured = TryParseStructuredTSQueryText(parts->text, context);
  if (!structured || !AsTSQueryOr(*structured)) {
    return nullptr;
  }
  return structured;
}

using TSQueryOperands = absl::InlinedVector<const duckdb::Expression*, 2>;

void CollectOrChain(duckdb::ClientContext& context,
                    const duckdb::Expression& expr, TSQueryOperands& out,
                    std::vector<std::unique_ptr<duckdb::Expression>>& parsed) {
  if (const auto* func = AsTSQueryOr(expr)) {
    for (const auto& child : func->GetChildren()) {
      CollectOrChain(context, *child, out, parsed);
    }
    return;
  }
  if (auto chain = TryParseFoldedOrChain(context, expr)) {
    parsed.push_back(std::move(chain));
    CollectOrChain(context, *parsed.back(), out, parsed);
    return;
  }
  out.push_back(&expr);
}

void FromTSQueryConjunction(BoolTarget parent, const FilterContext& ctx,
                            const SearchColumnInfo& column_info,
                            const duckdb::BoundFunctionExpression& func,
                            bool is_and) {
  SDB_ASSERT(func.GetChildren().size() == 2);
  const auto min_match = is_and ? 0 : TakeMinMatch(ctx);
  TSQueryOperands operands;
  std::vector<std::unique_ptr<duckdb::Expression>> parsed;
  for (const auto& child : func.GetChildren()) {
    if (min_match != 0) {
      CollectOrChain(ctx.client_context, *child, operands, parsed);
    } else {
      operands.push_back(child.get());
    }
  }
  if (min_match > operands.size()) {
    ThrowMinMatchAboveBranches(
      min_match, operands.size(),
      "K must be between 1 and the number of `||` branches.");
  }
  const auto group = AddGroup(MaybeNegated(parent, ctx, column_info),
                              is_and ? irs::Occur::Must : irs::Occur::Should);
  group.node->SetBoost(ctx.boost);
  auto sub_ctx = ctx.WithoutMinMatch();
  sub_ctx.boost = irs::kNoBoost;
  sub_ctx.negated = false;
  for (const auto* child : operands) {
    BuildTSQuery(group, sub_ctx, column_info, *child);
  }
  if (!is_and) {
    SetMinMatch(*group.node, std::max(min_match, uint32_t{1}));
  }
}

// TSQUERY `!!` -- prefix NOT. Flips ctx.negated and recurses; no new
// filter node is added at this level (the inner expression's emitter
// places itself in the `MustNot` bucket when ctx.negated is true).
void FromTSQueryNot(BoolTarget parent, const FilterContext& ctx,
                    const SearchColumnInfo& column_info,
                    const duckdb::BoundFunctionExpression& func) {
  SDB_ASSERT(func.GetChildren().size() == 1);
  auto neg = ctx;
  neg.negated = !ctx.negated;
  BuildTSQuery(parent, neg, column_info, *func.GetChildren()[0]);
}

// TSQUERY `^` -- boost. Multiplies the inherited ctx.boost by the
// factor and recurses into the inner expression.
void FromTSQueryBoost(BoolTarget parent, const FilterContext& ctx,
                      const SearchColumnInfo& column_info,
                      const duckdb::BoundFunctionExpression& func) {
  static constexpr std::string_view kSyntaxHint =
    "Example: ts_phrase('text') ^ 2.0. Factor must be >= 0; "
    "for composable boost use ::boost(K).";
  SDB_ASSERT(func.GetChildren().size() == 2);
  double factor_d;
  GetDoubleArg(*func.GetChildren()[1], factor_d, {"boost factor", kSyntaxHint});
  const auto factor = static_cast<irs::score_t>(factor_d);
  if (factor < 0.0f) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("boost factor must be >= 0, got ", factor),
                    ERR_HINT(kSyntaxHint));
  }
  BuildTSQuery(parent, ctx.WithBoost(factor), column_info,
               *func.GetChildren()[0]);
}

// `(...)::boost(K)` -- multiplies ctx.boost by the modifier's factor
// and recurses on the inner. Returns false if `peeled` carries no
// boost modifier; true if it claimed and dispatched the cast (any
// dispatch failure throws via the inner BuildTSQuery / BuildFts*).
const duckdb::Expression* TryPeelBoostCast(const duckdb::Expression& peeled,
                                           irs::score_t& factor) {
  if (!duckdb::BoundCastExpression::IsCast(peeled)) {
    return nullptr;
  }
  const auto& cast_expr =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled);
  const auto boost = TryGetBoostModifier(cast_expr.GetReturnType());
  if (!boost) {
    return nullptr;
  }
  factor = static_cast<irs::score_t>(*boost);
  return &duckdb::BoundCastExpression::Child(cast_expr);
}

bool TryDispatchBoostCast(BoolTarget parent, const FilterContext& ctx,
                          const SearchColumnInfo& column_info,
                          const duckdb::Expression& peeled) {
  irs::score_t factor;
  const auto* child = TryPeelBoostCast(peeled, factor);
  if (!child) {
    return false;
  }
  BuildTSQuery(parent, ctx.WithBoost(factor), column_info, *child);
  return true;
}

// `(...)::slop(N)` -- records the phrase-slop budget in ctx and recurses.
// Cast-only shape: slop-modifier casts throw at runtime, so they never
// fold into constants.
bool TryDispatchSlopCast(BoolTarget parent, const FilterContext& ctx,
                         const SearchColumnInfo& column_info,
                         const duckdb::Expression& peeled) {
  if (!duckdb::BoundCastExpression::IsCast(peeled)) {
    return false;
  }
  const auto& cast_expr =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled);
  const auto slop = TryGetSlopModifier(cast_expr.GetReturnType());
  if (!slop) {
    return false;
  }
  if (ctx.slop != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("::slop specified more than once"),
                    ERR_HINT("Apply ::slop(N) at most once per phrase."));
  }
  BuildTSQuery(parent, ctx.WithSlop(CheckedSlop(*slop)), column_info,
               duckdb::BoundCastExpression::Child(cast_expr));
  return true;
}

bool TryDispatchSqlBoostCast(BoolTarget filter, const FilterContext& ctx,
                             const duckdb::Expression& peeled) {
  irs::score_t factor;
  const auto* child = TryPeelBoostCast(peeled, factor);
  if (!child) {
    return false;
  }
  // ::boost is only meaningful inside an inverted-index match, so a child
  // predicate the index cannot claim is a user error even when building
  // speculatively.
  if (auto s = FromExpression(filter, ctx.WithBoost(factor), *child); !s.ok()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("::boost(K) used on a predicate the inverted index could not "
              "claim: ",
              s.message()),
      ERR_HINT("boost is only meaningful inside an inverted-index match. "
               "Move the boost into an `@@` match or remove it."));
  }
  return true;
}

// `(...)::tokenize('<name>')` -- 'keyword' bypasses tokenisation;
// any other name resolves via the catalog. Returns false if `peeled`
// carries no tokenize modifier.
const irs::Scorer* ResolveScoreOverride(const FilterContext& ctx,
                                        std::string_view expr) {
  if (expr.empty() || expr == irs::Unscored::type_name()) {
    return &irs::Unscored::Instance();
  }
  if (!ctx.scorer_sink) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("::score(...) is not supported in this context"),
      ERR_HINT("Use ::score(...) inside a WHERE predicate on an inverted "
               "index."));
  }
  auto owned = search::MakeScorer(
    search::ParseScorerExpression(&ctx.client_context, expr, "::score"));
  if (!owned) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("::score(...) is not a known scorer"));
  }
  auto& sink = *ctx.scorer_sink;
  if (auto known = absl::c_find_if(
        sink, [&](const auto& entry) { return entry->equals(*owned); });
      known != sink.end()) {
    return known->get();
  }
  const auto* scorer = owned.get();
  sink.emplace_back(std::move(owned));
  return scorer;
}

struct Claim {
  irs::BooleanFilter* group = nullptr;
  irs::Filter* leaf = nullptr;
};

Claim ClaimOf(irs::BooleanFilter& scope) {
  Claim claim;
  for (auto* node = &scope;;) {
    const auto required = node->Size(irs::Occur::Must);
    if (required + node->Size(irs::Occur::Should) != 1) {
      return claim;
    }
    const auto clauses =
      node->Filters(required == 1 ? irs::Occur::Must : irs::Occur::Should);
    if (clauses.empty()) {
      return claim;
    }
    if (clauses[0]->type() != irs::Type<irs::BooleanFilter>::id()) {
      claim.leaf = clauses[0].get();
      return claim;
    }
    claim.group = &irs::utils::downCast<irs::BooleanFilter>(*clauses[0]);
    node = claim.group;
  }
}

bool HasScorableLeaf(const irs::Filter& filter) {
  if (filter.type() != irs::Type<irs::BooleanFilter>::id()) {
    return !irs::IsConstScoreSingleton(filter.GetScorer());
  }
  const auto& node = irs::utils::downCast<irs::BooleanFilter>(filter);
  if (node.GetScorer()) {
    return !irs::IsConstScoreSingleton(node.GetScorer());
  }
  for (const auto occur : {irs::Occur::Must, irs::Occur::Should}) {
    for (const auto& clause : node.Bucket(occur).terms) {
      if (!irs::IsConstScoreSingleton(clause.scorer)) {
        return true;
      }
    }
    for (const auto& child : node.Filters(occur)) {
      if (HasScorableLeaf(*child)) {
        return true;
      }
    }
  }
  return false;
}

void ApplyScoreOverride(const FilterContext& ctx, irs::BooleanFilter& scope,
                        const irs::Scorer* scorer) {
  if (ctx.negated) {
    return;
  }
  const auto scored_clauses =
    scope.Size(irs::Occur::Must) + scope.Size(irs::Occur::Should);
  if (auto* leaf = ClaimOf(scope).leaf;
      leaf && leaf->GetScorer() == &irs::DefaultConstScore()) {
    leaf->SetScorer(scorer);
  }
  if (irs::NeedsTermStats(*scorer) && scored_clauses != 0 &&
      !HasScorableLeaf(scope)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("::score('", scorer->ToString(),
              "') cannot apply to a match that carries no term statistics"),
      ERR_HINT("Such a match weighs the same for every document. Use "
               "::score('constant(N)') or ::boost(N) here, or put the scorer "
               "on an AND / OR group that also matches an analyzed column."));
  }
  scope.SetScorer(scorer);
}

// A modifier claims exactly the clauses the inner build produced, and a
// bucket gives no way to name them afterwards -- the term side is sorted
// rather than appended -- so the build gets a node of its own.
std::unique_ptr<irs::BooleanFilter> OpenScope() {
  return std::make_unique<irs::BooleanFilter>();
}

BoolTarget ScopeTarget(const std::unique_ptr<irs::BooleanFilter>& scope) {
  return {scope.get(), irs::Occur::Must};
}

void CloseScope(BoolTarget parent, std::unique_ptr<irs::BooleanFilter> scope) {
  if (!scope->Empty()) {
    parent.Add(std::move(scope));
  }
}

irs::ScoreMergeType* WordsMerge(irs::Filter& filter) {
  const auto type = filter.type();
  if (type == irs::Type<irs::ByPrefix>::id()) {
    return &irs::utils::downCast<irs::ByPrefix>(filter)
              .mutable_options()
              ->merge;
  }
  if (type == irs::Type<irs::ByWildcard>::id()) {
    return &irs::utils::downCast<irs::ByWildcard>(filter)
              .mutable_options()
              ->merge;
  }
  if (type == irs::Type<irs::ByRegexp>::id()) {
    return &irs::utils::downCast<irs::ByRegexp>(filter)
              .mutable_options()
              ->merge;
  }
  if (type == irs::Type<irs::ByRange>::id()) {
    return &irs::utils::downCast<irs::ByRange>(filter).mutable_options()->merge;
  }
  if (type == irs::Type<irs::ByEditDistance>::id()) {
    return &irs::utils::downCast<irs::ByEditDistance>(filter)
              .mutable_options()
              ->merge;
  }
  return nullptr;
}

void ApplyMerge(irs::BooleanFilter& scope, TSQueryMerge merge) {
  if (merge == TSQueryMerge::Default) {
    return;
  }
  const auto type = merge == TSQueryMerge::Max ? irs::ScoreMergeType::Max
                                               : irs::ScoreMergeType::Sum;
  const auto claim = ClaimOf(scope);
  if (auto* leaf = claim.leaf) {
    if (leaf->GetScorer() == &irs::ForceConstScore()) {
      if (type == irs::ScoreMergeType::Sum) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("::merge('sum') cannot apply to a match that always scores "
                  "a constant"),
          ERR_HINT("Such a match scores its constant once per row, however "
                   "many of its terms the row holds."));
      }
      return;
    }
    if (auto* words = WordsMerge(*leaf)) {
      *words = type;
      return;
    }
  }
  if (!claim.group) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("::merge(...) applies to a boolean group or a "
                            "pattern match"),
                    ERR_HINT("Write it on an AND / OR of predicates, e.g. "
                             "(a @@ 'x' OR a @@ 'y')::merge('max'), or on a "
                             "prefix, wildcard, regular expression, range or "
                             "fuzzy match."));
  }
  claim.group->SetMergeType(type);
}

bool TryDispatchScoreCast(BoolTarget parent, const FilterContext& ctx,
                          const SearchColumnInfo& column_info,
                          const duckdb::Expression& peeled) {
  if (!duckdb::BoundCastExpression::IsCast(peeled)) {
    return false;
  }
  const auto& cast_expr =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled);
  auto expr = TryGetScoreModifier(cast_expr.GetReturnType());
  if (!expr) {
    return false;
  }
  const auto* scorer = ResolveScoreOverride(ctx, *expr);
  auto scope = OpenScope();
  BuildTSQuery(ScopeTarget(scope), ctx, column_info,
               duckdb::BoundCastExpression::Child(cast_expr));
  ApplyScoreOverride(ctx, *scope, scorer);
  CloseScope(parent, std::move(scope));
  return true;
}

bool TryDispatchMergeCast(BoolTarget parent, const FilterContext& ctx,
                          const SearchColumnInfo& column_info,
                          const duckdb::Expression& peeled) {
  if (!duckdb::BoundCastExpression::IsCast(peeled)) {
    return false;
  }
  const auto& cast_expr =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled);
  const auto merge = TryGetMergeModifier(cast_expr.GetReturnType());
  if (!merge) {
    return false;
  }
  auto scope = OpenScope();
  BuildTSQuery(ScopeTarget(scope), ctx, column_info,
               duckdb::BoundCastExpression::Child(cast_expr));
  ApplyMerge(*scope, *merge);
  CloseScope(parent, std::move(scope));
  return true;
}

template<typename Build>
void BuildWithValueMinMatch(const FilterContext& ctx, uint32_t min_match,
                            Build&& build) {
  if (ctx.min_match) {
    build(ctx);
    return;
  }
  uint32_t pending = min_match;
  build(ctx.WithMinMatch(&pending));
  if (pending > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("::min_match(", min_match, ") on a query with one branch"),
      ERR_HINT("A TSQUERY counts its branches when it is an OR: several "
               "words ('a b c'::min_match(2)), a `||` chain or ts_any(...). "
               "Anything else is one branch."));
  }
}

bool TryDispatchMinMatchCast(BoolTarget parent, const FilterContext& ctx,
                             const SearchColumnInfo& column_info,
                             const duckdb::Expression& peeled) {
  if (!duckdb::BoundCastExpression::IsCast(peeled)) {
    return false;
  }
  const auto& cast_expr =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled);
  const auto min_match = TryGetMinMatchModifier(cast_expr.GetReturnType());
  if (!min_match) {
    return false;
  }
  BuildWithValueMinMatch(ctx, *min_match, [&](const FilterContext& sub_ctx) {
    BuildTSQuery(parent, sub_ctx, column_info,
                 duckdb::BoundCastExpression::Child(cast_expr));
  });
  return true;
}

std::unique_ptr<irs::BooleanFilter> BuildSqlModifierScope(
  const FilterContext& ctx, const duckdb::Expression& child,
  std::string_view modifier, std::string_view hint) {
  auto scope = OpenScope();
  if (auto s = FromExpression(ScopeTarget(scope), ctx, child); !s.ok()) {
    ThrowUnclaimedModifier(modifier, s, hint);
  }
  return scope;
}

bool TryDispatchSqlScoreCast(BoolTarget filter, const FilterContext& ctx,
                             const duckdb::Expression& peeled) {
  if (!duckdb::BoundCastExpression::IsCast(peeled)) {
    return false;
  }
  const auto& cast_expr =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled);
  auto expr = TryGetScoreModifier(cast_expr.GetReturnType());
  if (!expr) {
    return false;
  }
  const auto* scorer = ResolveScoreOverride(ctx, *expr);
  auto scope = BuildSqlModifierScope(
    ctx, duckdb::BoundCastExpression::Child(cast_expr), "::score(...)",
    "score is only meaningful inside an inverted-index match. Move it into an "
    "`@@` match or remove it.");
  ApplyScoreOverride(ctx, *scope, scorer);
  CloseScope(filter, std::move(scope));
  return true;
}

bool TryDispatchSqlMergeCast(BoolTarget filter, const FilterContext& ctx,
                             const duckdb::Expression& peeled) {
  if (!duckdb::BoundCastExpression::IsCast(peeled)) {
    return false;
  }
  const auto& cast_expr =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled);
  const auto merge = TryGetMergeModifier(cast_expr.GetReturnType());
  if (!merge) {
    return false;
  }
  const auto& child = duckdb::BoundCastExpression::Child(cast_expr);
  auto scope = BuildSqlModifierScope(
    ctx, child, "::merge",
    "merge is only meaningful on an inverted-index boolean group.");
  if (child.GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONSTANT) {
    ApplyMerge(*scope, *merge);
  }
  CloseScope(filter, std::move(scope));
  return true;
}

size_t CountMinMatchBranches(const duckdb::Expression& operand) {
  const auto* cur = &UnwrapBoostBoolCoercion(operand);
  while (duckdb::BoundCastExpression::IsCast(*cur)) {
    const auto& type = cur->GetReturnType();
    if (TryGetMinMatchModifier(type)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("::min_match(K) on a group that already has a ::min_match"),
        ERR_HINT("A group takes one threshold. To count a group as one branch "
                 "of another, put it inside the outer OR: ((a OR b OR "
                 "c)::min_match(2) OR d)::min_match(2)."));
    }
    if (!HasGroupModifier(type)) {
      break;
    }
    cur = &UnwrapBoostBoolCoercion(duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*cur)));
  }
  if (cur->GetExpressionType() != duckdb::ExpressionType::CONJUNCTION_OR) {
    ThrowMinMatchWithoutOr();
  }
  return irs::utils::downCast<duckdb::BoundConjunctionExpression>(*cur)
    .GetChildren()
    .size();
}

bool TryDispatchSqlMinMatchCast(BoolTarget filter, const FilterContext& ctx,
                                const duckdb::Expression& peeled) {
  if (!duckdb::BoundCastExpression::IsCast(peeled)) {
    return false;
  }
  const auto& cast_expr =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled);
  const auto min_match = TryGetMinMatchModifier(cast_expr.GetReturnType());
  if (!min_match) {
    return false;
  }
  if (ctx.negated) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("NOT on a ::min_match(K) group is not supported"),
      ERR_HINT("Fewer than K of n branches is at least n-K+1 of their "
               "negations: (NOT a OR NOT b OR ...)::min_match(n-K+1)."));
  }
  const auto& operand = duckdb::BoundCastExpression::Child(cast_expr);
  const auto branches = CountMinMatchBranches(operand);
  CheckMinMatchGroup(cast_expr, *min_match, branches);
  auto scope =
    BuildSqlModifierScope(ctx, operand, "::min_match", kMinMatchUnclaimedHint);
  auto* group = ClaimOf(*scope).group;
  SDB_ASSERT(group && group->Size(irs::Occur::Should) == branches);
  SetMinMatch(*group, *min_match);
  CloseScope(filter, std::move(scope));
  return true;
}

bool HasQueryModifier(const duckdb::LogicalType& type) {
  return HasGroupModifier(type) || TryGetSlopModifier(type) ||
         TryGetMinMatchModifier(type);
}

const duckdb::Value* TryGetUnmodifiedConstant(const duckdb::Expression& expr) {
  const auto* cur = &expr;
  while (duckdb::BoundCastExpression::IsCast(*cur)) {
    if (HasQueryModifier(cur->GetReturnType())) {
      return nullptr;
    }
    cur = &duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*cur));
  }
  if (cur->GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONSTANT) {
    return nullptr;
  }
  return &irs::utils::downCast<duckdb::BoundConstantExpression>(*cur)
            .GetValue();
}

bool TryDispatchTokenizeCast(BoolTarget parent, const FilterContext& ctx,
                             const SearchColumnInfo& column_info,
                             const duckdb::Expression& peeled) {
  std::string_view tokenizer;
  const duckdb::Expression* expr = nullptr;
  const duckdb::Value* val = nullptr;
  if (duckdb::BoundCastExpression::IsCast(peeled)) {
    const auto& cast_expr =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(peeled);
    tokenizer = TryGetTokenizerModifier(cast_expr.GetReturnType());
    if (!tokenizer.empty()) {
      expr = &duckdb::BoundCastExpression::Child(cast_expr);
      val = TryGetUnmodifiedConstant(*expr);
      if (val && irs::pg::IsTsquery(val->type())) {
        val = nullptr;
      }
    }
  }
  if (tokenizer.empty()) {
    return false;
  }
  if (tokenizer == irs::KeywordTokenizer::type_name()) {
    if (val && !val->IsNull() &&
        val->type().id() == duckdb::LogicalTypeId::VARCHAR) {
      RejectSlopOnNonPhrase(ctx);
      BuildFtsTerm(parent, ctx, column_info, *val);
      return true;
    }
    if (expr) {
      BuildTSQuery(parent, ctx.WithTokenizer(ctx.identity), column_info, *expr);
      return true;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("::tokenize('keyword'): inner expression has unsupported "
              "shape"));
  }
  auto wrapper = ResolveTokenizerOrThrow(ctx, tokenizer, column_info);
  auto sub_ctx = ctx.WithTokenizer(*wrapper);
  if (val) {
    // Don't recurse on a folded constant: its type still carries the
    // modifier and would re-enter this branch.
    if (val->IsNull() || (val->type().id() != duckdb::LogicalTypeId::VARCHAR &&
                          val->type().id() != duckdb::LogicalTypeId::BLOB)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("::tokenize(<name>): inner value must be "
                              "VARCHAR or BLOB"));
    }
    RejectSlopOnNonPhrase(sub_ctx);
    BuildFtsTokens(parent, sub_ctx, column_info, duckdb::StringValue::Get(*val),
                   /*require_all=*/false);
    return true;
  }
  BuildTSQuery(parent, sub_ctx, column_info, *expr);
  return true;
}

// `@@` is commutative -- either side may be the column.
void FromTSQueryMatch(BoolTarget filter, const FilterContext& ctx,
                      const duckdb::Expression& lhs,
                      const duckdb::Expression& rhs) {
  const auto operand_info =
    [&](const duckdb::Expression& side) -> const SearchColumnInfo* {
    const auto& operand = UnwrapTSQueryCast(side);
    if (const auto* ref = TryGetColumnRef(operand)) {
      return FindSearchedColumnInfo(ctx, *ref);
    }
    return FindIndexedExpressionInfo(ctx, operand);
  };
  const auto* left_info = operand_info(lhs);
  const auto* right_info = operand_info(rhs);
  if (left_info && right_info) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("@@ has column references on both sides"),
      ERR_HINT("Wrap one side in 'word'::TSQUERY or a constructor "
               "(ts_phrase, ts_like, ...)."));
  }
  const auto* column_info = left_info ? left_info : right_info;
  SearchColumnInfo text;
  if (column_info
        ? !column_info->path.empty() &&
            column_info->logical_type == duckdb::LogicalType::VARCHAR
        : FoldJsonPath(ctx.column_getter, UnwrapTSQueryCast(lhs), text) ||
            FoldJsonPath(ctx.column_getter, UnwrapTSQueryCast(rhs), text)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("@@ searches the strings of an indexed JSON column, not the "
              "text of a path"),
      ERR_HINT("Write -> in place of ->> and #> in place of #>>, or index "
               "the text as an expression, as in "
               "USING inverted ((doc ->> 'key') dict)."));
  }
  if (!column_info) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("@@ requires an inverted-indexed column on one side"),
      ERR_HINT("Use: <indexed_col> @@ <tsquery_expr>, or query through the "
               "index relation (FROM <index_name>). CREATE INDEX ... USING "
               "inverted(<col>) if none exists."));
  }
  auto query = (left_info ? rhs : lhs).Copy();
  FoldStructuredConstants(ctx.client_context, query);
  if (column_info->index_fields) {
    BuildTSQuery(filter, ctx, *column_info, *query);
    return;
  }
  auto* tokenizer = column_info->tokenizer.analyzer.get();
  if (!tokenizer) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("@@ column has no analyzer (not a text-indexed column)"),
      ERR_HINT("Reindex the VARCHAR column with a text-search analyzer."));
  }
  BuildTSQuery(filter, ctx.WithTokenizer(*tokenizer), *column_info, *query);
}

absl::Status FromComparisonExpression(
  BoolTarget filter, const FilterContext& ctx,
  const duckdb::BoundFunctionExpression& cmp) {
  const auto* left = &duckdb::BoundComparisonExpression::Left(cmp);
  const auto* right = &duckdb::BoundComparisonExpression::Right(cmp);
  auto cmp_type = cmp.GetExpressionType();
  if (TryGetConstant(*left)) {
    if (!TryGetConstant(*right)) {
      std::swap(left, right);
      cmp_type = duckdb::FlipComparisonExpression(cmp_type);
    }
  } else if (ctx.expr_getter && !TryGetConstant(*right)) {
    if (FindColumnInfoForExpr(ctx, cmp)) {
      const duckdb::BoundConstantExpression value{duckdb::Value::BOOLEAN(true)};
      return FromBinaryEq<true>(filter, ctx, cmp, value, false);
    }
    const auto negated = NegatedComparison(cmp);
    if (FindColumnInfoForExpr(ctx, *negated)) {
      const duckdb::BoundConstantExpression value{
        duckdb::Value::BOOLEAN(false)};
      return FromBinaryEq<true>(filter, ctx, *negated, value, false);
    }
  }
  switch (cmp_type) {
    case duckdb::ExpressionType::COMPARE_EQUAL:
      return FromBinaryEq<true>(filter, ctx, *left, *right, false);
    case duckdb::ExpressionType::COMPARE_NOTEQUAL:
      return FromBinaryEq<true>(filter, ctx, *left, *right, true);
    case duckdb::ExpressionType::COMPARE_LESSTHAN:
    case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case duckdb::ExpressionType::COMPARE_GREATERTHAN:
    case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO: {
      auto op = GetComparisonOp(cmp_type);
      return FromComparison<true>(filter, ctx, *left, *right, op);
    }
    default:
      return absl::UnimplementedError(absl::StrCat(
        "Unsupported comparison type: ", static_cast<int>(cmp_type)));
  }
}

absl::Status FromOperatorExpression(
  BoolTarget filter, const FilterContext& ctx,
  const duckdb::BoundOperatorExpression& op_expr) {
  const auto op_type = op_expr.GetExpressionType();
  switch (op_type) {
    case duckdb::ExpressionType::OPERATOR_NOT: {
      SDB_ASSERT(op_expr.GetChildren().size() == 1);
      auto negated_ctx = ctx;
      negated_ctx.negated = !ctx.negated;
      return FromExpression(filter, negated_ctx, *op_expr.GetChildren()[0]);
    }
    case duckdb::ExpressionType::OPERATOR_IS_NULL:
      return FromIsNull(filter, ctx, op_expr);
    case duckdb::ExpressionType::OPERATOR_IS_NOT_NULL: {
      FilterContext sub_ctx = ctx;
      sub_ctx.negated = !ctx.negated;
      return FromIsNull(filter, sub_ctx, op_expr);
    }
    case duckdb::ExpressionType::COMPARE_IN:
      return FromIn<true>(filter, ctx, op_expr);
    case duckdb::ExpressionType::COMPARE_NOT_IN: {
      FilterContext sub_ctx = ctx;
      sub_ctx.negated = !ctx.negated;
      return FromIn<true>(filter, sub_ctx, op_expr);
    }
    default:
      return absl::UnimplementedError(
        absl::StrCat("Unsupported operator type: ", static_cast<int>(op_type)));
  }
}

absl::Status FromExpression(BoolTarget filter, const FilterContext& ctx,
                            const duckdb::Expression& expr) {
  // Peel the TSQUERY_MODIFIER -> BOOLEAN coercion that the WHERE-binder
  // inserts around `(predicate)::boost(K)` at the predicate root.
  if (TryDispatchSqlBoostCast(filter, ctx, UnwrapBoostBoolCoercion(expr))) {
    return absl::OkStatus();
  }
  if (TryDispatchSqlMergeCast(filter, ctx, UnwrapBoostBoolCoercion(expr))) {
    return absl::OkStatus();
  }
  if (TryDispatchSqlMinMatchCast(filter, ctx, UnwrapBoostBoolCoercion(expr))) {
    return absl::OkStatus();
  }

  if (TryDispatchSqlScoreCast(filter, ctx, UnwrapBoostBoolCoercion(expr))) {
    return absl::OkStatus();
  }
  if (duckdb::BoundComparisonExpression::IsComparison(expr)) {
    return FromComparisonExpression(
      filter, ctx, irs::utils::downCast<duckdb::BoundFunctionExpression>(expr));
  }
  if (expr.GetExpressionType() == duckdb::ExpressionType::COMPARE_BETWEEN) {
    return FromBetween(
      filter, ctx, irs::utils::downCast<duckdb::BoundFunctionExpression>(expr));
  }
  switch (expr.GetExpressionClass()) {
    case duckdb::ExpressionClass::BOUND_CONJUNCTION: {
      const auto& conj =
        irs::utils::downCast<duckdb::BoundConjunctionExpression>(expr);
      const auto conj_type = conj.GetExpressionType();
      if (conj_type == duckdb::ExpressionType::CONJUNCTION_AND) {
        return MakeGroup(filter, ctx, conj, /*is_and=*/true);
      }
      if (conj_type == duckdb::ExpressionType::CONJUNCTION_OR) {
        return MakeGroup(filter, ctx, conj, /*is_and=*/false);
      }
      return absl::UnimplementedError(absl::StrCat(
        "Unsupported conjunction type: ", static_cast<int>(conj_type)));
    }
    case duckdb::ExpressionClass::BOUND_OPERATOR:
      return FromOperatorExpression(
        filter, ctx,
        irs::utils::downCast<duckdb::BoundOperatorExpression>(expr));
    case duckdb::ExpressionClass::BOUND_FUNCTION:
      return FromFunctionExpression(
        filter, ctx,
        irs::utils::downCast<duckdb::BoundFunctionExpression>(expr));
    case duckdb::ExpressionClass::BOUND_CONSTANT: {
      const auto value =
        irs::utils::downCast<duckdb::BoundConstantExpression>(expr)
          .GetValue()
          .DefaultCastAs(duckdb::LogicalType::BOOLEAN);
      if (value.IsNull() || duckdb::BooleanValue::Get(value) == ctx.negated) {
        AddFilter<irs::Empty>(filter);
      } else {
        AddFilter<irs::All>(filter);
      }
      return absl::OkStatus();
    }
    default:
      return absl::UnimplementedError(
        absl::StrCat("Unsupported expression class: ",
                     static_cast<int>(expr.GetExpressionClass())));
  }
}

bool HoldsEveryValue(const duckdb::LogicalType& to,
                     const duckdb::LogicalType& from) {
  if (irs::pg::IsTsquery(to)) {
    return true;
  }
  if (to.id() == duckdb::LogicalTypeId::LIST ||
      to.id() == duckdb::LogicalTypeId::ARRAY) {
    return HoldsEveryValue(irs::analysis::ElementType(to),
                           irs::analysis::ElementType(from));
  }
  if (from.id() == to.id() && !from.IsNested() &&
      from.id() != duckdb::LogicalTypeId::DECIMAL &&
      from.id() != duckdb::LogicalTypeId::ENUM) {
    return true;
  }
  return duckdb::LogicalType::DefaultForceMaxLogicalType(from, to) == to;
}

}  // namespace

const duckdb::Value* TryGetConstant(const duckdb::Expression& expr) {
  const auto* cur = &expr;
  while (duckdb::BoundCastExpression::IsCast(*cur)) {
    const auto& child = duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*cur));
    if (!HoldsEveryValue(cur->GetReturnType(), child.GetReturnType())) {
      return nullptr;
    }
    cur = &child;
  }
  if (cur->GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONSTANT) {
    return nullptr;
  }
  return &irs::utils::downCast<duckdb::BoundConstantExpression>(*cur)
            .GetValue();
}

namespace {

const SearchColumnInfo* LookupColumnRef(
  const FilterContext& ctx, const duckdb::BoundColumnRefExpression& ref) {
  auto cache_it = ctx.column_cache.find(ref.Binding());
  if (cache_it != ctx.column_cache.end()) {
    SDB_ASSERT(cache_it->second.logical_type.id() !=
                 duckdb::LogicalTypeId::VARCHAR ||
               cache_it->second.tokenizer.analyzer);
    return &cache_it->second;
  }
  auto info = ctx.column_getter(ref);
  if (!info) {
    return nullptr;
  }
  info->logical_type = irs::analysis::ElementType(info->logical_type);
  return &ctx.column_cache.emplace(ref.Binding(), std::move(info.value()))
            .first->second;
}

bool KeyOnly(const SearchColumnInfo& info) {
  return !irs::field_limits::valid(info.field_id) &&
         irs::field_limits::valid(info.key_field);
}

const SearchColumnInfo* Keep(const FilterContext& ctx, SearchColumnInfo info) {
  ExprCacheKey key{.field = info.field_id,
                   .path = info.path,
                   .null_path = info.null_path,
                   .json_null = info.json_null,
                   .try_cast = info.try_cast,
                   .type = info.logical_type.id()};
  return &ctx.expr_cache.try_emplace(std::move(key), std::move(info))
            .first->second;
}

}  // namespace

const SearchColumnInfo* FindColumnRefInfo(
  const FilterContext& ctx, const duckdb::BoundColumnRefExpression& ref) {
  const auto* info = LookupColumnRef(ctx, ref);
  return info && !KeyOnly(*info) ? info : nullptr;
}

const SearchColumnInfo* FindSearchedColumnInfo(
  const FilterContext& ctx, const duckdb::BoundColumnRefExpression& ref) {
  const auto* column = FindColumnRefInfo(ctx, ref);
  if (!column || !column->paths) {
    return column;
  }
  auto info = ctx.column_getter(ref);
  SDB_ASSERT(info);
  SearchEveryPath(*info);
  return Keep(ctx, std::move(*info));
}

const duckdb::BoundColumnRefExpression* TryGetColumnRef(
  const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_COLUMN_REF) {
    return nullptr;
  }
  return &irs::utils::downCast<duckdb::BoundColumnRefExpression>(expr);
}

const SearchColumnInfo* FindKeyColumnInfo(const FilterContext& ctx,
                                          const duckdb::Expression& expr) {
  const auto* ref = TryGetColumnRef(expr);
  if (!ref) {
    return nullptr;
  }
  const auto* info = LookupColumnRef(ctx, *ref);
  return info && KeyOnly(*info) ? info : nullptr;
}

struct UnwrappedField {
  const duckdb::Expression* expr;
  std::optional<duckdb::LogicalType> override_type;
};

UnwrappedField UnwrapFieldCast(const duckdb::Expression& expr) {
  if (!duckdb::BoundCastExpression::IsCast(expr)) {
    return {&expr, std::nullopt};
  }
  const auto& c = irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
  return {&duckdb::BoundCastExpression::Child(c), c.GetReturnType()};
}

namespace {

struct IntegerKind {
  uint8_t bits;
  bool is_signed;
  uint8_t digits;
};

std::optional<IntegerKind> IntegerKindOf(duckdb::LogicalTypeId id) {
  using enum duckdb::LogicalTypeId;
  switch (id) {
    case TINYINT:
      return IntegerKind{.bits = 8, .is_signed = true, .digits = 3};
    case SMALLINT:
      return IntegerKind{.bits = 16, .is_signed = true, .digits = 5};
    case INTEGER:
      return IntegerKind{.bits = 32, .is_signed = true, .digits = 10};
    case BIGINT:
      return IntegerKind{.bits = 64, .is_signed = true, .digits = 19};
    case HUGEINT:
      return IntegerKind{.bits = 128, .is_signed = true, .digits = 39};
    case UTINYINT:
      return IntegerKind{.bits = 8, .is_signed = false, .digits = 3};
    case USMALLINT:
      return IntegerKind{.bits = 16, .is_signed = false, .digits = 5};
    case UINTEGER:
      return IntegerKind{.bits = 32, .is_signed = false, .digits = 10};
    case UBIGINT:
      return IntegerKind{.bits = 64, .is_signed = false, .digits = 20};
    case UHUGEINT:
      return IntegerKind{.bits = 128, .is_signed = false, .digits = 39};
    default:
      return std::nullopt;
  }
}

bool IsLosslessWidening(const duckdb::LogicalType& from,
                        const duckdb::LogicalType& to) {
  using enum duckdb::LogicalTypeId;
  if (from == to) {
    return true;
  }
  if (from.id() == FLOAT) {
    return to.id() == DOUBLE;
  }
  uint8_t to_width = 0;
  uint8_t to_scale = 0;
  if (to.id() == DECIMAL) {
    to.GetDecimalProperties(to_width, to_scale);
  }
  if (from.id() == DECIMAL) {
    uint8_t width = 0;
    uint8_t scale = 0;
    from.GetDecimalProperties(width, scale);
    return to.id() == DECIMAL && to_scale >= scale &&
           to_width - to_scale >= width - scale;
  }
  const auto source = IntegerKindOf(from.id());
  if (!source) {
    return false;
  }
  if (to.id() == DECIMAL) {
    return to_width - to_scale >= source->digits;
  }
  if (to.id() == DOUBLE) {
    return source->bits <= 32;
  }
  if (to.id() == FLOAT) {
    return source->bits <= 16;
  }
  const auto target = IntegerKindOf(to.id());
  if (!target) {
    return false;
  }
  if (source->is_signed) {
    return target->is_signed && target->bits >= source->bits;
  }
  return target->bits > source->bits ||
         (!target->is_signed && target->bits == source->bits);
}

bool KeepsValue(const duckdb::Expression& cast) {
  const auto& bound = duckdb::BoundCastExpression::GetBoundCast(
    irs::utils::downCast<duckdb::BoundFunctionExpression>(cast));
  return bound.UsesFunction(duckdb::DefaultCasts::NopCast) ||
         bound.UsesFunction(duckdb::DefaultCasts::ReinterpretCast);
}

}  // namespace

const SearchColumnInfo* FindColumnInfoForExpr(const FilterContext& ctx,
                                              const duckdb::Expression& expr) {
  if (!ComputedFromRowAlone(expr)) {
    return nullptr;
  }
  return FindIndexedExpressionInfo(ctx, expr);
}

const SearchColumnInfo* FindIndexedExpressionInfo(
  const FilterContext& ctx, const duckdb::Expression& expr) {
  if (const auto* col_ref = TryGetColumnRef(expr)) {
    const auto* info = FindColumnRefInfo(ctx, *col_ref);
    return info && !info->index_fields ? info : nullptr;
  }

  const auto unwrapped = UnwrapFieldCast(expr);
  std::optional<SearchColumnInfo> info;
  bool matched_unwrapped = false;
  if (ctx.expr_getter) {
    info = (*ctx.expr_getter)(expr);
    if (!info && unwrapped.expr != &expr) {
      info = (*ctx.expr_getter)(*unwrapped.expr);
      matched_unwrapped = static_cast<bool>(info);
    }
  }
  if (!info) {
    if (SearchColumnInfo folded;
        FoldJsonValue(ctx.column_getter, expr, folded)) {
      info = std::move(folded);
    } else if (unwrapped.expr != &expr &&
               FoldJsonValue(ctx.column_getter, *unwrapped.expr, folded)) {
      info = std::move(folded);
      matched_unwrapped = true;
    }
  }
  if (!info) {
    return nullptr;
  }

  info->logical_type = irs::analysis::ElementType(info->logical_type);

  if (matched_unwrapped && unwrapped.override_type) {
    info->try_cast =
      info->try_cast || (irs::IsJson(info->layout) && IsTryCast(expr));
    auto cast_type = *unwrapped.override_type;
    if (info->layout == irs::DictLayout::JsonList) {
      cast_type = irs::analysis::ElementType(cast_type);
    }
    if (irs::pg::IsInetOrCidr(cast_type) ||
        irs::pg::IsInetOrCidr(info->logical_type)) {
      if (cast_type != info->logical_type) {
        return nullptr;
      }
    } else if (!irs::IsJson(info->layout) &&
               term_dict::IsNumeric(info->logical_type.id())) {
      if (!IsLosslessWidening(info->logical_type, cast_type)) {
        return nullptr;
      }
    } else if (cast_type.id() != info->logical_type.id()) {
      if (!irs::IsJson(info->layout)) {
        return nullptr;
      }
      if (cast_type.id() == duckdb::LogicalTypeId::DOUBLE ||
          cast_type.id() == duckdb::LogicalTypeId::BOOLEAN) {
        info->logical_type = cast_type;
      } else if (cast_type.id() != duckdb::LogicalTypeId::BLOB) {
        return nullptr;
      }
    } else if (!irs::IsJson(info->layout) && !KeepsValue(expr)) {
      return nullptr;
    }
  }

  if (!term_dict::IsIndexable(info->logical_type)) {
    return nullptr;
  }
  return Keep(ctx, std::move(*info));
}

namespace {

bool IsTextConstant(const duckdb::Value& value) {
  const auto id = value.type().id();
  return id == duckdb::LogicalTypeId::VARCHAR ||
         id == duckdb::LogicalTypeId::STRING_LITERAL ||
         id == duckdb::LogicalTypeId::BLOB;
}

bool IsExactNumber(const duckdb::LogicalType& type) {
  return type.id() == duckdb::LogicalTypeId::DECIMAL ||
         IntegerKindOf(type.id());
}

struct DecimalText {
  bool negative;
  std::string_view whole;
  std::string_view fraction;
};

DecimalText SplitDecimal(std::string_view text) {
  const bool negative = text.starts_with('-');
  if (negative) {
    text.remove_prefix(1);
  }
  const auto dot = text.find('.');
  auto whole = text.substr(0, dot);
  auto fraction =
    dot == std::string_view::npos ? std::string_view{""} : text.substr(dot + 1);
  while (whole.starts_with('0')) {
    whole.remove_prefix(1);
  }
  while (fraction.ends_with('0')) {
    fraction.remove_suffix(1);
  }
  return {.negative = negative && !(whole.empty() && fraction.empty()),
          .whole = whole,
          .fraction = fraction};
}

int CompareDecimalText(std::string_view lhs, std::string_view rhs) {
  const auto a = SplitDecimal(lhs);
  const auto b = SplitDecimal(rhs);
  if (a.negative != b.negative) {
    return a.negative ? -1 : 1;
  }
  int order = 0;
  if (a.whole.size() != b.whole.size()) {
    order = a.whole.size() < b.whole.size() ? -1 : 1;
  } else if (const int whole = a.whole.compare(b.whole); whole != 0) {
    order = whole < 0 ? -1 : 1;
  } else if (const int fraction = a.fraction.compare(b.fraction);
             fraction != 0) {
    order = fraction < 0 ? -1 : 1;
  }
  return a.negative ? -order : order;
}

struct ColumnCast {
  duckdb::Value value;
  int outside = 0;
};

ColumnCast CastToColumn(const duckdb::Value& value,
                        const duckdb::LogicalType& type) {
  if (value.type() == type) {
    return {.value = value};
  }
  std::string error;
  if (auto cast = value.DefaultTryCastAs(type, &error)) {
    return {.value = std::move(*cast)};
  }
  if (!IsTextConstant(value)) {
    if (value.type().IsNumeric() && type.IsNumeric()) {
      const bool above = duckdb::ValueOperations::GreaterThan(
        value, duckdb::Value::Numeric(value.type(), 0));
      if (type.id() == duckdb::LogicalTypeId::FLOAT) {
        constexpr auto kInf = std::numeric_limits<float>::infinity();
        return {.value = duckdb::Value::FLOAT(above ? kInf : -kInf)};
      }
      return {.value = duckdb::Value{}, .outside = above ? 1 : -1};
    }
    if (const auto max =
          duckdb::Value::MaximumValue(type).DefaultTryCastAs(value.type());
        max && duckdb::ValueOperations::GreaterThan(value, *max)) {
      return {.value = duckdb::Value{}, .outside = 1};
    }
    if (const auto min =
          duckdb::Value::MinimumValue(type).DefaultTryCastAs(value.type());
        min && duckdb::ValueOperations::GreaterThanEquals(*min, value)) {
      return {.value = duckdb::Value{}, .outside = -1};
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG(error));
}

int CastOrder(const duckdb::Value& cast, const duckdb::Value& value) {
  if (cast.type() == value.type() || IsTextConstant(value) ||
      (IntegerKindOf(value.type().id()) && IsExactNumber(cast.type()))) {
    return 0;
  }
  if (IsExactNumber(cast.type()) && IsExactNumber(value.type())) {
    return CompareDecimalText(cast.ToString(), value.ToString());
  }
  if (duckdb::ValueOperations::GreaterThan(cast, value)) {
    return 1;
  }
  return duckdb::ValueOperations::GreaterThan(value, cast) ? -1 : 0;
}

template<typename F>
void WithNumericValue(const duckdb::LogicalType& type,
                      const duckdb::Value& value, F&& f) {
  SDB_ASSERT(value.type() == type);
  const bool numeric = term_dict::DispatchNumericKind(
    term_dict::IndexedKind(type), [&]<duckdb::LogicalTypeId Kind>() {
      f(term_dict::PromoteNumericValue(term_dict::NumericValueOf<Kind>(
        [&]<typename T>() { return value.GetValueUnsafe<T>(); })));
    });
  SDB_ASSERT(numeric);
}

struct NumericBound {
  enum class Kind : uint8_t {
    Unbounded,
    Term,
    Empty,
  };

  Kind kind = Kind::Unbounded;
  irs::bstring term;
  bool strict = false;
};

NumericBound ResolveNumericBound(const duckdb::LogicalType& type,
                                 const duckdb::Value& value, bool upper,
                                 bool strict) {
  auto cast = CastToColumn(value, type);
  if (cast.outside != 0) {
    const bool above = cast.outside > 0;
    strict = above != upper;
    if (strict && !type.IsTemporal()) {
      return {.kind = NumericBound::Kind::Empty};
    }
    cast = CastToColumn(above ? duckdb::Value::MaximumValue(type)
                              : duckdb::Value::MinimumValue(type),
                        type);
  } else if (const int order = CastOrder(cast.value, value); order != 0) {
    strict = upper ? order > 0 : order < 0;
  }
  NumericBound bound{.kind = NumericBound::Kind::Term, .strict = strict};
  WithNumericValue(type, cast.value,
                   [&](auto v) { irs::SetGranularNumericTerm(bound.term, v); });
  return bound;
}

void SetNumericBound(irs::ByGranularRangeOptions::range_type& range, bool upper,
                     NumericBound&& bound) {
  SDB_ASSERT(bound.kind != NumericBound::Kind::Empty);
  auto& term = upper ? range.max : range.min;
  auto& type = upper ? range.max_type : range.min_type;
  if (bound.kind == NumericBound::Kind::Unbounded) {
    term.clear();
    type = irs::BoundType::Unbounded;
    return;
  }
  term = std::move(bound.term);
  type = bound.strict ? irs::BoundType::Exclusive : irs::BoundType::Inclusive;
}

bool TryEncodeTerm(irs::DictLayout layout, const duckdb::LogicalType& type,
                   const duckdb::Value& value, irs::TermClause& out) {
  const auto type_id = type.id();
  if (type_id == duckdb::LogicalTypeId::VARCHAR ||
      type_id == duckdb::LogicalTypeId::BLOB) {
    out.dict = {.layout = layout, .member = irs::DictMember::Strings};
    out.term.assign(AsRawBytes(value));
    return true;
  }
  if (type_id == duckdb::LogicalTypeId::BOOLEAN) {
    out.dict = irs::BoolsOf(layout, BoolConstant(value));
    out.term.clear();
    return true;
  }
  if (term_dict::IsNumeric(type_id)) {
    out.dict = irs::NumbersOf(layout);
    WithNumericValue(type, value,
                     [&](auto v) { irs::SetGranularNumericTerm(out.term, v); });
    return true;
  }
  return false;
}

}  // namespace

std::optional<duckdb::Value> ExactColumnValue(const duckdb::LogicalType& type,
                                              const duckdb::Value& value) {
  if (!term_dict::IsNumeric(type.id())) {
    return value;
  }
  auto cast = CastToColumn(value, type);
  if (cast.outside != 0 || CastOrder(cast.value, value) != 0) {
    return std::nullopt;
  }
  return std::move(cast.value);
}

void AddNumericRange(BoolTarget target, const FilterContext& ctx,
                     const SearchColumnInfo& info, const duckdb::Value* min,
                     bool min_strict, const duckdb::Value* max,
                     bool max_strict) {
  const auto& type = info.logical_type;
  NumericBound lower;
  NumericBound upper;
  if (min) {
    lower = ResolveNumericBound(type, *min, false, min_strict);
  }
  if (max) {
    upper = ResolveNumericBound(type, *max, true, max_strict);
  }
  if (lower.kind == NumericBound::Kind::Empty ||
      upper.kind == NumericBound::Kind::Empty) {
    AddFilter<irs::Empty>(target);
    return;
  }
  auto& range = AddFilter<irs::ByGranularRange>(target);
  SetField(range, info, irs::NumbersOf(info.layout));
  range.SetBoost(ctx.boost);
  SetLeafScorer(range, info);
  auto& bounds = range.mutable_options()->range;
  SetNumericBound(bounds, false, std::move(lower));
  SetNumericBound(bounds, true, std::move(upper));
}

absl::Status SetupTermClause(irs::TermClause& clause,
                             const SearchColumnInfo& column_info,
                             const duckdb::Value& value) {
  SDB_ASSERT(!value.IsNull(),
             "UNKNOWN and Nulls should be handled as part of IS NULL operator. "
             "For regular filter it should be just irs::Empty!");

  auto type_id = column_info.logical_type.id();

  if (!term_dict::IsIndexable(type_id)) {
    return absl::UnimplementedError(absl::StrCat(
      "Unsupported type id ", static_cast<int>(type_id), " for filter"));
  }

  if (!TryEncodeTerm(column_info.layout, column_info.logical_type, value,
                     clause)) {
    return absl::UnimplementedError(absl::StrCat(
      "Unsupported type for term filter: ", static_cast<int>(type_id)));
  }

  clause.field = FieldOf(column_info);
  return absl::OkStatus();
}

// Sees through the transit casts
// between string-ish types and the TSQUERY struct family in both
// directions of implicit promotion:
//   - VARCHAR -> TSQUERY  (bare string literals into TSQUERY contexts)
//   - TSQUERY -> VARCHAR  (TSQUERY-typed children flowing into VARCHAR
//     mirror overloads of `##`, e.g. ts_phrase('a') ## 1, where DuckDB
//     wraps the LHS in BOUND_CAST<VARCHAR>)
//   - TOK <-> TSQ / VARCHAR transit casts that DON'T carry a tokenize
//     modifier on the cast's return_type. Modifier-bearing casts are
//     preserved here so the BuildTSQuery walker can read the override
//     before continuing to dispatch the inner expression.
// Iterative because casts can chain (e.g. ts_phrase('x')::tokenize('y')
// inside @@ becomes BoundCast<TSQ>(BoundCast<TOK-mod-y>(PHRASE)) -- we
// peel the outer transit cast and stop at the modifier-bearing cast).
const duckdb::Expression& UnwrapTSQueryCast(const duckdb::Expression& expr) {
  const auto is_stringish = [](const duckdb::LogicalType& type) {
    return type.id() == duckdb::LogicalTypeId::VARCHAR ||
           type.id() == duckdb::LogicalTypeId::BLOB ||
           type.id() == duckdb::LogicalTypeId::STRING_LITERAL;
  };
  const duckdb::Expression* cur = &expr;
  while (duckdb::BoundCastExpression::IsCast(*cur)) {
    const auto& cast =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*cur);
    const auto& target = cast.GetReturnType();
    const auto& source =
      duckdb::BoundCastExpression::Child(cast).GetReturnType();
    // Modifier-bearing casts must be preserved so the walker sees them.
    if (!TryGetTokenizerModifier(target).empty() || HasQueryModifier(target)) {
      break;
    }
    // Peel transit casts between string-ish types and the TSQUERY
    // struct family only -- a plain VARCHAR->VARCHAR cast must stay.
    const auto in_family = [&](const duckdb::LogicalType& type) {
      return irs::pg::IsTsquery(type) || is_stringish(type);
    };
    if ((!irs::pg::IsTsquery(target) && !irs::pg::IsTsquery(source)) ||
        !in_family(target) || !in_family(source)) {
      break;
    }
    cur = &duckdb::BoundCastExpression::Child(cast);
  }
  return *cur;
}

template<typename T>
bool TryCoerce(const duckdb::Value& val, duckdb::LogicalTypeId target_id,
               T& out) {
  if (val.type().id() == target_id) {
    out = val.GetValue<T>();
    return true;
  }
  const auto coerced = val.DefaultTryCastAs(duckdb::LogicalType{target_id});
  if (!coerced) {
    return false;
  }
  out = coerced->GetValue<T>();
  return true;
}

namespace {

[[noreturn]] void ThrowArgError(const ArgError& err, std::string_view suffix) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG(err.label, suffix), ERR_HINT(err.hint));
}

}  // namespace

void GetVarcharArg(const duckdb::Expression& expr, std::string& out,
                   ArgError err) {
  const auto& unwrapped = UnwrapTSQueryCast(expr);
  const auto* val = TryGetConstant(unwrapped);
  if (!val || val->IsNull()) {
    ThrowArgError(err, " must be a non-null VARCHAR constant");
  }
  if (irs::pg::IsTsquery(val->type())) {
    auto parts = TryGetTSQueryParts(*val);
    if (!parts) {
      ThrowArgError(err, " must be a non-null VARCHAR constant");
    }
    if (!parts->tokenizer.empty() || parts->boost != 1.0f) {
      ThrowArgError(err, " must not carry boost or tokenize modifiers");
    }
    out = std::move(parts->text);
    return;
  }
  if (val->type().id() == duckdb::LogicalTypeId::BLOB) {
    out = duckdb::StringValue::Get(*val);
    return;
  }
  if (!TryCoerce(*val, duckdb::LogicalTypeId::VARCHAR, out)) {
    ThrowArgError(err, " must be a VARCHAR constant");
  }
}

void GetIntArg(const duckdb::Expression& expr, int64_t& out, ArgError err) {
  const auto* val = TryGetConstant(expr);
  if (!val || val->IsNull()) {
    ThrowArgError(err, " must be a non-null INTEGER constant");
  }
  if (!TryCoerce(*val, duckdb::LogicalTypeId::BIGINT, out)) {
    ThrowArgError(err, " must be an INTEGER constant");
  }
}

void GetBoolArg(const duckdb::Expression& expr, bool& out, ArgError err) {
  const auto* val = TryGetConstant(expr);
  if (!val || val->IsNull()) {
    ThrowArgError(err, " must be a non-null BOOLEAN constant");
  }
  if (!TryCoerce(*val, duckdb::LogicalTypeId::BOOLEAN, out)) {
    ThrowArgError(err, " must be a BOOLEAN constant");
  }
}

void GetDoubleArg(const duckdb::Expression& expr, double& out, ArgError err) {
  const auto* val = TryGetConstant(expr);
  if (!val || val->IsNull()) {
    ThrowArgError(err, " must be a non-null numeric constant");
  }
  if (!TryCoerce(*val, duckdb::LogicalTypeId::DOUBLE, out)) {
    ThrowArgError(err, " must be a numeric constant");
  }
}

// All From* entry points throw THROW_SQL_ERROR on failure.
void FromPhrase(BoolTarget, const FilterContext&, const SearchColumnInfo&,
                const duckdb::BoundFunctionExpression&);
void FromNGram(BoolTarget, const FilterContext&, const SearchColumnInfo&,
               const duckdb::BoundFunctionExpression&);
void FromLevenshtein(BoolTarget, const FilterContext&, const SearchColumnInfo&,
                     const duckdb::BoundFunctionExpression&);
void FromTerm(BoolTarget, const FilterContext&, const SearchColumnInfo&,
              const duckdb::BoundFunctionExpression&);
void FromLike(BoolTarget, const FilterContext&, const SearchColumnInfo&,
              const duckdb::BoundFunctionExpression&);
void FromPrefix(BoolTarget, const FilterContext&, const SearchColumnInfo&,
                const duckdb::BoundFunctionExpression&);
void FromTokenize(BoolTarget, const FilterContext&, const SearchColumnInfo&,
                  const duckdb::BoundFunctionExpression&);
void FromHalfRange(BoolTarget, const FilterContext&, const SearchColumnInfo&,
                   const duckdb::BoundFunctionExpression&,
                   std::string_view label, bool is_lower, bool inclusive);
void FromRegexp(BoolTarget, const FilterContext&, const SearchColumnInfo&,
                const duckdb::BoundFunctionExpression&);
void FromBetween(BoolTarget, const FilterContext&, const SearchColumnInfo&,
                 const duckdb::BoundFunctionExpression&);
void FromCompound(BoolTarget, const FilterContext&, const SearchColumnInfo&,
                  const duckdb::BoundFunctionExpression&);
void FromAnyAllOf(BoolTarget, const FilterContext&, const SearchColumnInfo&,
                  const duckdb::BoundFunctionExpression&, bool is_any);
void FromPlainToTsquery(BoolTarget, const FilterContext&,
                        const SearchColumnInfo&,
                        const duckdb::BoundFunctionExpression&);
void FromTsqueryPhrase(BoolTarget, const FilterContext&,
                       const SearchColumnInfo&,
                       const duckdb::BoundFunctionExpression&);
void FromToTsquery(BoolTarget, const FilterContext&, const SearchColumnInfo&,
                   const duckdb::BoundFunctionExpression&);
void FromWebsearchToTsquery(BoolTarget, const FilterContext&,
                            const SearchColumnInfo&,
                            const duckdb::BoundFunctionExpression&);
void FromTSQueryPhraseSeq(BoolTarget, const FilterContext&,
                          const SearchColumnInfo&,
                          const duckdb::BoundFunctionExpression&);

TSQueryOp ClassifyTSQueryFunction(std::string_view name) {
  return magic_enum::enum_cast<TSQueryOp>(name).value_or(TSQueryOp::Unknown);
}

void ThrowMinMatchAboveBranches(uint32_t min_match, size_t branches,
                                std::string_view hint) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("::min_match(", min_match, ") on an OR of ", branches, " branches"),
    ERR_HINT(hint));
}

namespace {

// Throws if a ::slop(N) budget reached a leaf that cannot consume it.
// Only FromPhrase (ts_phrase / phraseto_tsquery) consumes slop.
void RejectSlopOnNonPhrase(const FilterContext& ctx) {
  if (ctx.slop > 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("::slop(N) is only valid on a phrase"),
                    ERR_HINT("Apply ::slop to ts_phrase(...), e.g. "
                             "ts_phrase('a b c')::slop(2)."));
  }
}

void RejectWholeIndexOperand(const SearchColumnInfo& column_info,
                             std::string_view what) {
  if (column_info.index_fields) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(what,
              " needs a column operand: a whole-index operand takes only "
              "to_tsquery"),
      ERR_HINT("Name the fields in to_tsquery, e.g. tableoid @@ "
               "to_tsquery('title:fox OR body:dog'), or put an indexed column "
               "on the left of @@."));
  }
}

void BuildTSQueryValue(BoolTarget parent, const FilterContext& ctx,
                       const SearchColumnInfo& column_info,
                       const duckdb::Value& value) {
  auto parts = TryGetTSQueryParts(value);
  if (!parts) {
    AddFilter<irs::Empty>(parent);
    return;
  }
  const auto structured =
    TryParseStructuredTSQueryText(parts->text, ctx.client_context);
  if (!structured) {
    RejectWholeIndexOperand(column_info, "a bare string");
  }
  // Only a modifier needs the clauses named afterwards, so only a modifier
  // pays for the node that names them.
  const bool scoped =
    !parts->scorer.empty() || parts->merge != TSQueryMerge::Default;
  auto scope = scoped ? OpenScope() : nullptr;
  const auto into = scoped ? ScopeTarget(scope) : parent;
  const auto emit = [&](const FilterContext& sub_ctx) {
    if (structured) {
      BuildTSQuery(into, sub_ctx, column_info, *structured);
    } else {
      RejectSlopOnNonPhrase(sub_ctx);
      BuildFtsTokens(into, sub_ctx, column_info, parts->text,
                     /*require_all=*/false);
    }
  };
  if (parts->slop != 0 && ctx.slop != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("::slop specified more than once"),
                    ERR_HINT("Apply ::slop(N) at most once per phrase."));
  }
  const auto boosted = parts->slop != 0
                         ? ctx.WithBoost(parts->boost).WithSlop(parts->slop)
                         : ctx.WithBoost(parts->boost);
  const auto* scorer =
    parts->scorer.empty() ? nullptr : ResolveScoreOverride(ctx, parts->scorer);
  const auto build = [&](const FilterContext& sub_ctx) {
    if (parts->tokenizer.empty()) {
      emit(sub_ctx);
    } else if (parts->tokenizer == irs::KeywordTokenizer::type_name()) {
      emit(sub_ctx.WithTokenizer(sub_ctx.identity));
    } else {
      auto wrapper =
        ResolveTokenizerOrThrow(ctx, parts->tokenizer, column_info);
      emit(sub_ctx.WithTokenizer(*wrapper));
    }
  };
  if (parts->min_match != 0) {
    BuildWithValueMinMatch(boosted, parts->min_match, build);
  } else {
    build(boosted);
  }
  if (!scoped) {
    return;
  }
  if (scorer) {
    ApplyScoreOverride(ctx, *scope, scorer);
  }
  ApplyMerge(*scope, parts->merge);
  CloseScope(parent, std::move(scope));
}

}  // namespace

void BuildTSQuery(BoolTarget parent, const FilterContext& ctx,
                  const SearchColumnInfo& column_info,
                  const duckdb::Expression& expr) {
  const duckdb::Expression& unwrapped = UnwrapTSQueryCast(expr);

  // Trivial-constant short-circuit: NULL -> Empty, true -> All,
  // false -> Empty. Surfaces as either a NULL TSQUERY constant or a
  // BoundCast<TSQUERY> wrapping a BOOLEAN constant. Works at any
  // TSQUERY position thanks to the recursive walker.
  if (duckdb::BoundCastExpression::IsCast(unwrapped)) {
    const auto& child = duckdb::BoundCastExpression::Child(
      irs::utils::downCast<duckdb::BoundFunctionExpression>(unwrapped));
    if (child.GetReturnType().id() == duckdb::LogicalTypeId::BOOLEAN) {
      const auto* val = TryGetConstant(child);
      if (!val) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("BOOLEAN inside TSQUERY must be a constant"),
                        ERR_HINT("Use a literal true / false / NULL."));
      }
      RejectSlopOnNonPhrase(ctx);
      if (val->IsNull() || !val->GetValue<bool>()) {
        AddFilter<irs::Empty>(parent);
      } else {
        AddFilter<irs::All>(parent);
      }
      return;
    }
  }
  if (const auto* val = TryGetConstant(unwrapped); val && val->IsNull()) {
    RejectSlopOnNonPhrase(ctx);
    AddFilter<irs::Empty>(parent);
    return;
  }

  if (TryDispatchBoostCast(parent, ctx, column_info, unwrapped)) {
    return;
  }

  if (TryDispatchTokenizeCast(parent, ctx, column_info, unwrapped)) {
    return;
  }

  if (TryDispatchSlopCast(parent, ctx, column_info, unwrapped)) {
    return;
  }

  if (TryDispatchScoreCast(parent, ctx, column_info, unwrapped)) {
    return;
  }

  if (TryDispatchMergeCast(parent, ctx, column_info, unwrapped)) {
    return;
  }

  if (TryDispatchMinMatchCast(parent, ctx, column_info, unwrapped)) {
    return;
  }

  if (unwrapped.GetExpressionClass() ==
      duckdb::ExpressionClass::BOUND_CONSTANT) {
    const auto& val =
      irs::utils::downCast<duckdb::BoundConstantExpression>(unwrapped)
        .GetValue();
    if (val.IsNull()) {
      RejectSlopOnNonPhrase(ctx);
      AddFilter<irs::Empty>(parent);
      return;
    }
    if (irs::pg::IsTsquery(val.type())) {
      // Slop is not rejected up front: structured text re-binds below
      // and the dispatched leaf decides (FromPhrase consumes the
      // budget, everything else rejects). Plain text rejects inside
      // BuildTSQueryValue.
      BuildTSQueryValue(parent, ctx, column_info, val);
      return;
    }
    RejectSlopOnNonPhrase(ctx);
    RejectWholeIndexOperand(column_info, "a bare string");
    if (val.type().id() == duckdb::LogicalTypeId::VARCHAR ||
        val.type().id() == duckdb::LogicalTypeId::BLOB) {
      BuildFtsTokens(parent, ctx, column_info, duckdb::StringValue::Get(val),
                     /*require_all=*/false);
      return;
    }
    if (const auto column = column_info.logical_type.id();
        column == duckdb::LogicalTypeId::VARCHAR ||
        column == duckdb::LogicalTypeId::BLOB) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CANNOT_COERCE),
        ERR_MSG("cannot search a text column for a value of type ",
                val.type().ToString()),
        ERR_HINT("Write the search term as text, for example '1'::boost(2)."));
    }
    BuildFtsTerm(parent, ctx, column_info, val);
    return;
  }

  if (unwrapped.GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_FUNCTION) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Unsupported TSQUERY expression class: ",
                            static_cast<int>(unwrapped.GetExpressionClass())),
                    ERR_HINT("Use a TSQUERY constructor (ts_phrase, ts_like, "
                             "...) or 'literal'::TSQUERY."));
  }

  const auto& func =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(unwrapped);
  const auto op =
    irs::pg::IsTsquery(func.GetReturnType())
      ? ClassifyTSQueryFunction(func.Function().GetName().GetIdentifierName())
      : TSQueryOp::Unknown;

  constexpr TSQueryOp kMinMatchOps[] = {TSQueryOp::Or, TSQueryOp::Any,
                                        TSQueryOp::Tokenize, TSQueryOp::Boost};
  if (ctx.min_match && !absl::c_linear_search(kMinMatchOps, op)) {
    return BuildTSQuery(parent, ctx.WithoutMinMatch(), column_info, expr);
  }

  // Only the phrase emitters consume ctx.slop. Any other op carrying a
  // non-zero slop (ts_like('x')::slop(2); ## which builds a phrase but
  // ignores ctx.slop) is rejected to avoid silently dropping the budget.
  if (op != TSQueryOp::Phrase && op != TSQueryOp::PhraseToTsquery) {
    RejectSlopOnNonPhrase(ctx);
  }

  constexpr TSQueryOp kWholeIndexOps[] = {TSQueryOp::ToTSQuery, TSQueryOp::Or,
                                          TSQueryOp::And, TSQueryOp::Not,
                                          TSQueryOp::Boost};
  if (op != TSQueryOp::Unknown && !absl::c_linear_search(kWholeIndexOps, op)) {
    RejectWholeIndexOperand(column_info,
                            func.Function().GetName().GetIdentifierName());
  }

  switch (op) {
    case TSQueryOp::Phrase:
      return FromPhrase(parent, ctx, column_info, func);
    case TSQueryOp::Term:
      return FromTerm(parent, ctx, column_info, func);
    case TSQueryOp::Like:
      return FromLike(parent, ctx, column_info, func);
    case TSQueryOp::Prefix:
      return FromPrefix(parent, ctx, column_info, func);
    case TSQueryOp::NGram:
      return FromNGram(parent, ctx, column_info, func);
    case TSQueryOp::Fuzzy:
      return FromLevenshtein(parent, ctx, column_info, func);
    case TSQueryOp::Or:
      return FromTSQueryConjunction(parent, ctx, column_info, func,
                                    /*is_and=*/false);
    case TSQueryOp::And:
      return FromTSQueryConjunction(parent, ctx, column_info, func,
                                    /*is_and=*/true);
    case TSQueryOp::Not:
      return FromTSQueryNot(parent, ctx, column_info, func);
    case TSQueryOp::Boost:
      return FromTSQueryBoost(parent, ctx, column_info, func);
    case TSQueryOp::PhraseSeq:
      return FromTSQueryPhraseSeq(parent, ctx, column_info, func);
    case TSQueryOp::PhraseToTsquery:
      return FromPhrase(parent, ctx, column_info, func);
    case TSQueryOp::Any:
      return FromAnyAllOf(parent, ctx, column_info, func, /*is_any=*/true);
    case TSQueryOp::All:
      return FromAnyAllOf(parent, ctx, column_info, func, /*is_any=*/false);
    case TSQueryOp::Compound:
      return FromCompound(parent, ctx, column_info, func);
    case TSQueryOp::Between:
      return FromBetween(parent, ctx, column_info, func);
    case TSQueryOp::Regexp:
      return FromRegexp(parent, ctx, column_info, func);
    case TSQueryOp::Less:
      return FromHalfRange(parent, ctx, column_info, func, "ts_lt",
                           /*is_lower=*/false, /*inclusive=*/false);
    case TSQueryOp::LessEq:
      return FromHalfRange(parent, ctx, column_info, func, "ts_le",
                           /*is_lower=*/false, /*inclusive=*/true);
    case TSQueryOp::Greater:
      return FromHalfRange(parent, ctx, column_info, func, "ts_gt",
                           /*is_lower=*/true, /*inclusive=*/false);
    case TSQueryOp::GreaterEq:
      return FromHalfRange(parent, ctx, column_info, func, "ts_ge",
                           /*is_lower=*/true, /*inclusive=*/true);
    case TSQueryOp::Tokenize:
      return FromTokenize(parent, ctx, column_info, func);
    case TSQueryOp::PlainToTsquery:
      return FromPlainToTsquery(parent, ctx, column_info, func);
    case TSQueryOp::WebsearchToTsquery:
      return FromWebsearchToTsquery(parent, ctx, column_info, func);
    case TSQueryOp::TsqueryPhrase:
      return FromTsqueryPhrase(parent, ctx, column_info, func);
    case TSQueryOp::ToTSQuery:
      return FromToTsquery(parent, ctx, column_info, func);
    case TSQueryOp::Unknown:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Not a TSQUERY-producing function: ",
                func.Function().GetName().GetIdentifierName()),
        ERR_HINT("Use a TSQUERY constructor (ts_phrase, ts_like, ts_between, "
                 "ts_ngram, ts_levenshtein, ts_regexp, ts_any, ts_all, "
                 "ts_compound, ...) or 'literal'::TSQUERY."));
  }
  SDB_UNREACHABLE();
}

namespace {

absl::Status FromConjunct(BoolTarget filter, const FilterContext& ctx,
                          const duckdb::Expression& conjunct) {
  if (conjunct.GetRewriteGuard() != duckdb::RewriteGuard::DERIVED) {
    return FromExpression(filter, ctx, conjunct);
  }
  auto scope = OpenScope();
  if (auto s = FromExpression(ScopeTarget(scope), ctx, conjunct); !s.ok()) {
    return s;
  }
  ApplyScoreOverride(ctx, *scope, &irs::Unscored::Instance());
  CloseScope(filter, std::move(scope));
  return absl::OkStatus();
}

bool AddPatternCandidates(BoolTarget filter, const FilterContext& ctx,
                          const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  StringPattern pattern;
  SearchColumnInfo text;
  if (!ReadStringPattern(
         irs::utils::downCast<duckdb::BoundFunctionExpression>(expr), pattern)
         .ok() ||
      !pattern.builtin || pattern.negated ||
      !FoldJsonText(ctx.column_getter, *pattern.input, text)) {
    return false;
  }
  auto condition = OpenScope();
  if (!FromStringPattern(ScopeTarget(condition), ctx, text, pattern).ok()) {
    return false;
  }
  AddStringCandidates(filter, text, LiteralPrefix(pattern),
                      std::move(condition));
  return true;
}

bool AddNarrowing(BoolTarget filter, const FilterContext& ctx,
                  const duckdb::Expression& expr, bool declined) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONJUNCTION) {
    if (!declined && !MatchesJsonText(expr, ctx.expr_getter)) {
      auto scope = OpenScope();
      if (FromExpression(ScopeTarget(scope), ctx, expr).ok()) {
        CloseScope(filter, std::move(scope));
        return true;
      }
    }
    if (MatchesJsonText(expr, nullptr)) {
      return AddPatternCandidates(filter, ctx, expr);
    }
    return AddJsonCandidates(filter, ctx, expr);
  }
  const bool all =
    expr.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_AND;
  auto node = std::make_unique<irs::BooleanFilter>();
  const BoolTarget group{node.get(),
                         all ? irs::Occur::Must : irs::Occur::Should};
  for (const auto& child :
       irs::utils::downCast<duckdb::BoundConjunctionExpression>(expr)
         .GetChildren()) {
    if (!AddNarrowing(group, ctx, *child, /*declined=*/false) && !all) {
      return false;
    }
  }
  if (node->Empty()) {
    return false;
  }
  if (!all) {
    SetMinMatch(*node, 1);
  }
  filter.Add(std::move(node));
  return true;
}

template<typename Build>
auto WithFilterContext(const ColumnGetter& column_getter,
                       duckdb::ClientContext& context,
                       const ExpressionGetter& expr_getter,
                       FilterScorers* scorers, Build&& build) {
  irs::KeywordTokenizer identity;
  duckdb::column_binding_map_t<SearchColumnInfo> column_cache;
  ExprCache expr_cache;
  const auto levenshtein_max_terms =
    duckdb::Settings::Get<"sdb_levenshtein_max_terms", uint32_t>(context);

  return build(FilterContext{
    .negated = false,
    .column_getter = column_getter,
    .expr_getter = expr_getter ? &expr_getter : nullptr,
    .column_cache = column_cache,
    .expr_cache = expr_cache,
    .identity = identity,
    .tokenizer = identity,
    .client_context = context,
    .levenshtein_max_terms = levenshtein_max_terms,
    .scorer_sink = scorers,
  });
}

}  // namespace

bool MatchesJsonText(const duckdb::Expression& expr,
                     const ExpressionGetter* keys) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    StringPattern pattern;
    if (ReadStringPattern(
          irs::utils::downCast<duckdb::BoundFunctionExpression>(expr), pattern)
          .ok() &&
        pattern.builtin && ReadsJsonText(*pattern.input)) {
      return !keys || !(*keys)(*pattern.input);
    }
  }
  return duckdb::ExpressionIterator::AnyChild(
    expr, [&](const duckdb::Expression& child) {
      return MatchesJsonText(child, keys);
    });
}

absl::Status MakeSearchFilter(
  irs::BooleanFilter& root,
  std::span<const std::unique_ptr<duckdb::Expression>> conjuncts,
  const ColumnGetter& column_getter, duckdb::ClientContext& context,
  const ExpressionGetter& expr_getter, FilterScorers* scorers) {
  return WithFilterContext(
    column_getter, context, expr_getter, scorers,
    [&](const FilterContext& ctx) {
      for (const auto& expr : conjuncts) {
        SDB_ASSERT(expr);
        if (auto s = FromConjunct({&root, irs::Occur::Must}, ctx, *expr);
            !s.ok()) {
          return s;
        }
      }
      return absl::OkStatus();
    });
}

std::unique_ptr<irs::BooleanFilter> MakeConjunctFilter(
  const std::unique_ptr<duckdb::Expression>& conjunct,
  const ColumnGetter& column_getter, duckdb::ClientContext& context,
  const ExpressionGetter& expr_getter, FilterScorers* scorers) {
  auto node = std::make_unique<irs::BooleanFilter>();
  const auto status = MakeSearchFilter(*node, {&conjunct, 1}, column_getter,
                                       context, expr_getter, scorers);
  if (!status.ok() || node->Empty()) {
    return nullptr;
  }
  return node;
}

std::unique_ptr<irs::BooleanFilter> MakeNarrowingFilter(
  const duckdb::Expression& declined_conjunct,
  const ColumnGetter& column_getter, duckdb::ClientContext& context,
  const ExpressionGetter& expr_getter) {
  return WithFilterContext(
    column_getter, context, expr_getter, nullptr,
    [&](const FilterContext& ctx) -> std::unique_ptr<irs::BooleanFilter> {
      auto scope = OpenScope();
      if (!AddNarrowing(ScopeTarget(scope), ctx, declined_conjunct,
                        /*declined=*/true)) {
        return nullptr;
      }
      ApplyScoreOverride(ctx, *scope, &irs::Unscored::Instance());
      return scope;
    });
}

}  // namespace sdb::connector
