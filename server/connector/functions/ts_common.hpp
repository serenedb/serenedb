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

#include <duckdb/catalog/permissions.hpp>
#include <duckdb/catalog/role_graph.hpp>
#include <duckdb/planner/column_binding_map.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/levenshtein_filter.hpp>
#include <iresearch/search/filters/phrase_filter.hpp>
#include <iresearch/search/filters/range_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/scorers/constant_score.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <iresearch/types.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/containers/tracked_strings.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/wildcard_utils.hpp>
#include <magic_enum/magic_enum.hpp>
#include <utility>

#include "connector/functions/ts_query_codec.h"
#include "connector/search_filter_builder.hpp"
#include "connector/term_dict.h"
#include "search/memory_account.h"

namespace irs::analysis {

class ShingleTokenizer;

}  // namespace irs::analysis
namespace sdb::connector {

struct ExprCacheKey {
  irs::field_id field;
  duckdb::LogicalTypeId type;

  bool operator==(const ExprCacheKey&) const = default;
};

template<typename H>
H AbslHashValue(H h, const ExprCacheKey& key) {
  return H::combine(std::move(h), key.field, key.type);
}

using ExprCache = irs::containers::NodeHashMap<ExprCacheKey, SearchColumnInfo>;

struct FilterContext {
  bool negated = false;
  irs::score_t boost = irs::kNoBoost;
  irs::PosAttr::value_t slop = 0;
  const ColumnGetter& column_getter;
  const ExpressionGetter* expr_getter = nullptr;
  duckdb::column_binding_map_t<SearchColumnInfo>& column_cache;
  ExprCache& expr_cache;
  irs::analysis::Tokenizer& identity;
  irs::analysis::Tokenizer& tokenizer;
  duckdb::ClientContext& client_context;
  const duckdb::RoleAccess* role = nullptr;
  duckdb::optional_ptr<const duckdb::vector<duckdb::CatalogSearchEntry>>
    search_path;
  uint32_t levenshtein_max_terms = 50;
  FilterScorers* scorer_sink = nullptr;
  uint32_t* min_match = nullptr;

  irs::TrackedAllocator<> Alloc() const {
    return search::SessionAccount(client_context);
  }

  FilterContext WithTokenizer(irs::analysis::Tokenizer& tokenizer) const {
    return {
      .negated = negated,
      .boost = boost,
      .slop = slop,
      .column_getter = column_getter,
      .expr_getter = expr_getter,
      .column_cache = column_cache,
      .expr_cache = expr_cache,
      .identity = identity,
      .tokenizer = tokenizer,
      .client_context = client_context,
      .role = role,
      .search_path = search_path,
      .levenshtein_max_terms = levenshtein_max_terms,
      .scorer_sink = scorer_sink,
      .min_match = min_match,
    };
  }

  FilterContext WithBoost(irs::score_t factor) const {
    auto out = *this;
    out.boost = boost * factor;
    return out;
  }

  FilterContext WithSlop(irs::PosAttr::value_t value) const {
    auto out = *this;
    out.slop = value;
    return out;
  }

  FilterContext WithMinMatch(uint32_t* pending) const {
    auto out = *this;
    out.min_match = pending;
    return out;
  }

  FilterContext WithCall(const duckdb::BoundFunctionExpression& call) const {
    auto out = *this;
    out.role = &duckdb::Role(client_context, call.BoundRole());
    out.search_path = call.BoundSearchPath().get();
    return out;
  }

  FilterContext WithoutMinMatch() const { return WithMinMatch(nullptr); }
};

inline uint32_t TakeMinMatch(const FilterContext& ctx) {
  if (!ctx.min_match) {
    return 0;
  }
  return std::exchange(*ctx.min_match, 0);
}

void RecordWrittenMinMatchBranches(duckdb::Expression& expr);

uint32_t WrittenMinMatchBranches(const duckdb::BoundFunctionExpression& cast);

[[noreturn]] void ThrowMinMatchAboveBranches(uint32_t min_match,
                                             size_t branches,
                                             std::string_view hint);

inline BoolTarget MaybeNegated(BoolTarget parent, const FilterContext& ctx,
                               const SearchColumnInfo& info) {
  return ctx.negated ? NegateScoped(parent, info) : parent;
}

inline const irs::Scorer* LeafScorer(const SearchColumnInfo& info) {
  const auto type = info.logical_type.id();
  return type == duckdb::LogicalTypeId::VARCHAR ||
             type == duckdb::LogicalTypeId::BLOB
           ? nullptr
           : &irs::ForceConstScore();
}

inline void SetLeafScorer(irs::Filter& filter, const SearchColumnInfo& info) {
  if (const auto* scorer = LeafScorer(info)) {
    filter.SetScorer(scorer);
  }
}

template<typename Filter, typename... Args>
Filter& AddMaybeNegated(BoolTarget parent, const FilterContext& ctx,
                        const SearchColumnInfo& info, Args&&... args) {
  return AddFilter<Filter>(MaybeNegated(parent, ctx, info),
                           std::forward<Args>(args)...);
}

// A boolean comparison is the union of the values it accepts: `b = v` is
// one value, `b <> v` the other, an ordering one, both or none.
void AddBools(BoolTarget parent, const SearchColumnInfo& info,
              bool accept_false, bool accept_true, irs::score_t boost);

const duckdb::Value* TryGetConstant(const duckdb::Expression& expr);

inline size_t PositionalArgumentCount(
  const duckdb::BoundFunctionExpression& call) {
  return call.GetChildren().size() - call.Function().GetNamedArguments().size();
}

inline const duckdb::Expression* NamedArgument(
  const duckdb::BoundFunctionExpression& call, std::string_view name) {
  const auto& names = call.Function().GetNamedArguments();
  const auto it = absl::c_find(names, name);
  if (it == names.end()) {
    return nullptr;
  }
  return call
    .GetChildren()[PositionalArgumentCount(call) + (it - names.begin())]
    .get();
}

inline const duckdb::vector<duckdb::Value>& ListOrArrayChildren(
  const duckdb::Value& value) {
  return value.type().id() == duckdb::LogicalTypeId::ARRAY
           ? duckdb::ArrayValue::GetChildren(value)
           : duckdb::ListValue::GetChildren(value);
}

const duckdb::Expression& UnwrapTSQueryCast(const duckdb::Expression& expr);

struct ArgError {
  std::string_view label;
  std::string_view hint;
};

void GetVarcharArg(const duckdb::Expression& expr, std::string& out,
                   ArgError err);
inline bool IsBlob(const duckdb::Expression& expr) {
  return expr.GetReturnType().id() == duckdb::LogicalTypeId::BLOB;
}
inline bool ComparesBytes(const SearchColumnInfo& column_info,
                          const duckdb::BoundFunctionExpression& func) {
  return TermsAreBytes(column_info) || IsBlob(*func.GetChildren()[0]);
}
void GetIntArg(const duckdb::Expression& expr, int64_t& out, ArgError err);
void GetBoolArg(const duckdb::Expression& expr, bool& out, ArgError err);
void GetDoubleArg(const duckdb::Expression& expr, double& out, ArgError err);

void AddNumericRange(BoolTarget target, const FilterContext& ctx,
                     const SearchColumnInfo& info, const duckdb::Value* min,
                     bool min_strict, const duckdb::Value* max,
                     bool max_strict);

// Throws THROW_SQL_ERROR on invalid arguments: ts_* syntax is only
// reachable through the inverted index, so there is no fallback plan.
void BuildTSQuery(BoolTarget parent, const FilterContext& ctx,
                  const SearchColumnInfo& column_info,
                  const duckdb::Expression& expr);

void BuildFtsPhrase(BoolTarget parent, const FilterContext& ctx,
                    const SearchColumnInfo& column_info, std::string_view text);
void BuildFtsTerm(BoolTarget parent, const FilterContext& ctx,
                  const SearchColumnInfo& column_info,
                  const duckdb::Value& value);
void BuildFtsTokens(BoolTarget parent, const FilterContext& ctx,
                    const SearchColumnInfo& column_info, std::string_view text,
                    bool require_all);
void BuildFtsWord(BoolTarget parent, const FilterContext& ctx,
                  const SearchColumnInfo& column_info, std::string_view text);
bool MatchesPhrases(const SearchColumnInfo& column_info);

class TokenGroups {
 public:
  explicit TokenGroups(irs::TrackedAllocator<> alloc)
    : _terms{alloc}, _ends{irs::TrackedAllocator<uint32_t>{alloc}} {}

  void Append(std::span<const duckdb::string_t> terms,
              std::span<const uint32_t> pos);
  void Push(std::string_view term);

  size_t size() const noexcept { return _ends.size(); }
  bool empty() const noexcept { return _ends.empty(); }

  size_t Begin(size_t group) const noexcept {
    return group == 0 ? 0 : _ends[group - 1];
  }
  size_t End(size_t group) const noexcept { return _ends[group]; }

  std::span<const duckdb::string_t> Group(size_t group) const noexcept {
    return std::span{_terms.begin(), _terms.end()}.subspan(
      Begin(group), End(group) - Begin(group));
  }

  irs::containers::TrackedStrings& Terms() noexcept { return _terms; }

 private:
  irs::containers::TrackedStrings _terms;
  irs::TrackedVector<uint32_t> _ends;
};

void AddTokenGroups(BoolTarget parent, irs::field_id field, irs::DictRef dict,
                    TokenGroups& groups, size_t min_match, irs::score_t boost,
                    const irs::Scorer* scorer = nullptr);

const SearchColumnInfo* FindColumnInfoForExpr(const FilterContext& ctx,
                                              const duckdb::Expression& expr);
const SearchColumnInfo* FindIndexedExpressionInfo(
  const FilterContext& ctx, const duckdb::Expression& expr);

// Pointers reference constants in the bound expression tree;
// nullptr means an unbounded side (NULL).
struct RangeArgs {
  const duckdb::Value* min = nullptr;
  const duckdb::Value* max = nullptr;
  bool min_incl = false;
  bool max_incl = false;
};
// All Parse*/Fill*/Extract*/Flatten*/Attach*/Emit* helpers below throw
// THROW_SQL_ERROR on any failure -- callers don't need to wrap.
RangeArgs ParseRangeArgs(const duckdb::BoundFunctionExpression& func);
// Phrase-part ranges compare verbatim bounds against indexed terms.
// Standalone ranges instead analyze each bound with the column's tokenizer.
void FillByRangeOptionsVarchar(const RangeArgs& args, irs::ByRangeOptions& out);

// ts_levenshtein-as-part dispatch.
struct LevenshteinArgs {
  std::string text;
  int64_t distance = 1;
  bool with_transpositions = true;
  bool starts_with = false;
  bool bytes = false;
  // Literal prefix that must match exactly; only the suffix beyond it
  // participates in edit-distance computation. Empty by default.
  std::string prefix;
};
LevenshteinArgs ParseLevenshteinArgs(
  const duckdb::BoundFunctionExpression& func, const SearchColumnInfo& column);
void FillByEditDistanceOptions(const LevenshteinArgs& args,
                               irs::ByEditDistanceOptions& out,
                               size_t max_terms);

struct RegexpArgs {
  std::string pattern;
  irs::RegexpSyntax syntax = irs::RegexpSyntax::Perl;
};
RegexpArgs ParseRegexpArgs(const duckdb::BoundFunctionExpression& func);

void CheckLikePattern(std::string_view pattern);

// ts_any/ts_all arg unpacker: handles single TSQUERY, TSQUERY[]
// (extracts elements), and the optional min_should_match suffix.
// `synthesised` collects any temporary expressions the unpacker
// constructs (so their lifetime extends past return).
void ExtractAnyAllOfArgs(
  const duckdb::BoundFunctionExpression& func, bool is_any,
  std::vector<const duckdb::Expression*>& args,
  std::vector<duckdb::unique_ptr<duckdb::Expression>>& synthesised,
  uint32_t& min_match);

// Phrase-sequence representation, shared between FromTSQueryPhraseSeq
// (the `##` operator) and tsquery_phrase
struct PhraseGap {
  size_t min = 0;
  size_t max = 0;
};

struct PhraseSeq {
  std::vector<const duckdb::Expression*> parts;
  std::vector<PhraseGap> gaps;
  std::optional<PhraseGap> pending;
};
PhraseGap ParsePhraseSeqGap(const duckdb::Expression& expr);
void FlattenPhraseSeq(const duckdb::Expression& expr, PhraseSeq& seq);
void AttachPart(PhraseSeq& seq, const duckdb::Expression& next);
void EmitPhraseSeq(BoolTarget parent, const FilterContext& ctx,
                   const SearchColumnInfo& column_info, const PhraseSeq& seq);

irs::analysis::ShingleTokenizer* ShingleOf(const SearchColumnInfo& column_info);
irs::analysis::ShingleTokenizer* QueryShingle(
  const FilterContext& ctx, const SearchColumnInfo& column_info);
irs::analysis::Tokenizer& PhraseAnalyzer(const FilterContext& ctx,
                                         const SearchColumnInfo& column_info);

struct PhraseField {
  const SearchColumnInfo* info = nullptr;
  const irs::analysis::ShingleTokenizer* shingle = nullptr;
};

void PlanPhrases(irs::Filter& root, duckdb::ClientContext& context,
                 absl::FunctionRef<PhraseField(irs::field_id)> field_of);

enum class TSQueryOp {
  Unknown,
  Phrase,
  Term,
  Like,
  Prefix,
  NGram,
  Fuzzy,
  Any,
  All,
  Between,
  Regexp,
  Less,
  LessEq,
  Greater,
  GreaterEq,
  Tokenize,
  PlainToTsquery,
  PhraseToTsquery,
  WebsearchToTsquery,
  TsqueryPhrase,
  Or,
  And,
  Not,
  Boost,
  PhraseSeq,
  ToTSQuery,
  Compound,
};

TSQueryOp ClassifyTSQueryFunction(std::string_view name);

std::string_view TryGetTokenizerModifier(const duckdb::LogicalType& type);
std::optional<double> TryGetBoostModifier(const duckdb::LogicalType& type);
std::optional<int64_t> TryGetSlopModifier(const duckdb::LogicalType& type);
std::optional<std::string> TryGetScoreModifier(const duckdb::LogicalType& type);
std::optional<TSQueryMerge> TryGetMergeModifier(
  const duckdb::LogicalType& type);
std::optional<uint32_t> TryGetMinMatchModifier(const duckdb::LogicalType& type);

bool HasGroupModifier(const duckdb::LogicalType& type);

const duckdb::Expression& PeelGroupModifiers(const duckdb::Expression& expr);

}  // namespace sdb::connector
