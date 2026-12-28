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

#include <absl/strings/str_cat.h>

#include <cstdint>
#include <optional>
#include <utility>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/tokenizers/shingle.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/filters/range.hpp"
#include "iresearch/search/filters/shingle_phrase.hpp"
#include "iresearch/search/match/compiled_phrase.hpp"
#include "iresearch/search/queries/phrase.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/string/string.hpp"
#include "server/function/search/search.hpp"
#include "server/function/search/ts_common.hpp"
#include "server/function/search/ts_query_codec.hpp"
#include "server/planner/expression/cast.hpp"

namespace sdb::connector {

irs::analysis::ShingleTokenizer* ShingleOf(
  const SearchColumnInfo& column_info) {
  auto* tokenizer = column_info.tokenizer.analyzer.get();
  if (!tokenizer ||
      tokenizer->type() != irs::Type<irs::analysis::ShingleTokenizer>::id()) {
    return nullptr;
  }
  return &irs::utils::downCast<irs::analysis::ShingleTokenizer>(*tokenizer);
}

irs::analysis::ShingleTokenizer* QueryShingle(
  const FilterContext& ctx, const SearchColumnInfo& column_info) {
  auto* shingle = ShingleOf(column_info);
  return shingle == &ctx.tokenizer ? shingle : nullptr;
}

namespace {

constexpr int64_t kMaxDistance = irs::pos_limits::max();
constexpr int64_t kMaxGap = kMaxDistance - 1;

PhraseGap ParsePhraseGap(const duckdb::Value& val, std::string_view label,
                         std::string_view hint,
                         std::optional<size_t> arg_index = std::nullopt) {
  auto error = [&](auto&&... msg) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(label, std::forward<decltype(msg)>(msg)...,
              arg_index ? absl::StrCat(" (argument ", *arg_index, ")")
                        : std::string{}),
      ERR_HINT(hint));
  };
  auto coerce = [&](const duckdb::Value& v) -> int64_t {
    duckdb::Value out;
    if (!TryCastExactInt64(v, out)) {
      error(" gap must be a non-null non-negative integer, got ", v.ToString(),
            " of type ", v.type().ToString());
    }
    auto raw = out.GetValue<int64_t>();
    if (raw < 0) {
      error(" gap must be >= 0, got ", raw);
    }
    if (raw > kMaxGap) {
      error(" gap too large: ", raw, " (at most ", kMaxGap, ")");
    }
    return raw;
  };

  const auto id = val.type().id();
  if (id == duckdb::LogicalTypeId::LIST || id == duckdb::LogicalTypeId::ARRAY) {
    const auto& children = ListOrArrayChildren(val);
    if (children.size() != 2) {
      error(" interval gap must be a 2-element list [min, max], got ",
            children.size(), " elements");
    }
    auto min = coerce(children[0]);
    if (children[1].IsNull()) {
      return {.min = static_cast<size_t>(min) + 1,
              .max = irs::pos_limits::kOpenGap};
    }
    auto max = coerce(children[1]);
    if (min > max) {
      error(" interval gap must satisfy 0 <= min <= max, got [", min, ", ", max,
            "]");
    }
    return {.min = static_cast<size_t>(min) + 1,
            .max = static_cast<size_t>(max) + 1};
  }
  auto raw = coerce(val);
  return {.min = static_cast<size_t>(raw) + 1,
          .max = static_cast<size_t>(raw) + 1};
}

using PositionedTokens = irs::ValueTokens<irs::TokenLayout::TermsPos>;

void AppendTokenSlots(irs::ByPhraseOptions& options,
                      const PositionedTokens& tokens, PhraseGap gap) {
  const auto terms = tokens.terms();
  const auto pos = tokens.pos();
  for (size_t i = 0; i < terms.size();) {
    const auto term = terms[i].AsBytesView();
    size_t end = i + 1;
    bool same = true;
    for (; end < terms.size() && pos[end] == pos[i]; ++end) {
      same = same && terms[end].AsBytesView() == term;
    }
    if (same) {
      options.push_back<irs::ByTermOptions>(gap.min, gap.max).term = term;
    } else {
      auto& set = options.push_back<irs::TermSetOptions>(gap.min, gap.max);
      for (size_t k = i; k < end; ++k) {
        set.terms.emplace(terms[k].AsBytesView());
      }
    }
    if (end < terms.size()) {
      const size_t step = pos[end] - pos[i];
      gap = {.min = step, .max = step};
    }
    i = end;
  }
}

void AddPhrase(BoolTarget parent, const FilterContext& ctx,
               const SearchColumnInfo& column_info,
               irs::ByPhraseOptions&& options) {
  const auto field_id = column_info.field_id;
  if (options.size() == 1) {
    if (const auto* set =
          std::get_if<irs::TermSetOptions>(&options.begin()->part)) {
      std::vector<irs::bstring> terms(set->terms.begin(), set->terms.end());
      auto& node = AddTermSet(MaybeNegated(parent, ctx, column_info), field_id,
                              TextOf(column_info), terms, 1);
      node.SetMergeType(irs::ScoreMergeType::Max);
      node.SetBoost(ctx.boost);
      return;
    }
  }
  auto& phrase = AddMaybeNegated<irs::ByPhrase>(parent, ctx, column_info);
  phrase.SetBoost(ctx.boost);
  SetField(phrase, column_info);
  *phrase.mutable_options() = std::move(options);
}

bool HasPositions(const SearchColumnInfo& column_info) {
  return irs::IsSubsetOf(irs::PhraseQuery::kRequiredFeatures,
                         column_info.tokenizer.features);
}

void CheckTokens(const SearchColumnInfo& column_info,
                 duckdb::ClientContext& context, irs::ByPhraseOptions& options,
                 bool words, std::string_view label, std::string_view hint) {
  if (HasPositions(column_info)) {
    return;
  }
  if (!column_info.tokenizer.analyzer.get_deleter().pool) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(label,
              " on a column without a text search dictionary matches only "
              "whole values"),
      ERR_HINT("Index the column with a text search dictionary, ", hint, "."));
  }
  if (!MatchesPhrases(column_info)) {
    if (column_info.layout == irs::DictLayout::JsonList) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(label, " on a list of JSON values needs positions"),
        ERR_HINT("Add `position` to the dictionary, ", hint, "."));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(label,
              " on a column without positions needs the column's text in "
              "the index"),
      ERR_HINT("Add `position` to the dictionary, keep the column's text in "
               "the index with `INCLUDE` or an expression's value with "
               "`included()`, ",
               hint, "."));
  }
  options.set_text(
    column_info.text,
    [source = column_info.tokenizer.analyzer.get_deleter().pool,
     context = &context, words] -> std::shared_ptr<irs::analysis::Tokenizer> {
      std::shared_ptr<irs::analysis::Tokenizer> tokenizer =
        irs::analysis::TokenizerPool::Acquire(source, *context);
      if (!words) {
        return tokenizer;
      }
      auto& shingle =
        irs::utils::downCast<irs::analysis::ShingleTokenizer>(*tokenizer);
      return {tokenizer, &shingle.Base()};
    });
}

void PlanShingles(const irs::analysis::ShingleTokenizer& shingle,
                  const SearchColumnInfo& column_info,
                  irs::ByPhraseOptions& options, std::string_view label,
                  duckdb::ClientContext& context) {
  static constexpr std::string_view kHint =
    "or raise `max_gram` to the phrase length";
  if (options.size() == 1) {
    if (!shingle.OutputUnigrams()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(label,
                " on a shingle column without unigrams can't match a single "
                "word"),
        ERR_HINT("Single words aren't indexed; search for ",
                 shingle.MinShingle(),
                 " or more words, or create the dictionary with "
                 "`output_unigrams := true`."));
    }
    return;
  }
  if (auto cover =
        irs::ShingleCover(shingle, options, HasPositions(column_info))) {
    options = std::move(*cover);
    CheckTokens(column_info, context, options, true, label, kHint);
    return;
  }
  if (!shingle.OutputUnigrams()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(label,
              " on a shingle column without unigrams supports only "
              "phrases its shingles cover"),
      ERR_HINT("Slop, interval gaps and pattern parts match unigrams; "
               "create the dictionary with `output_unigrams := true`."));
  }
  if (shingle.Separator().empty() && irs::HasPatternParts(options)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(label,
              " pattern parts on a shingle column need a token separator"),
      ERR_HINT("Without a separator a shingle can't be told apart from "
               "a word; create the dictionary with a non-empty "
               "`token_separator`."));
  }
  options.set_word_separator(shingle.Separator());
  CheckTokens(column_info, context, options, true, label, kHint);
}

std::optional<irs::bstring> PlanPhrase(
  const irs::analysis::ShingleTokenizer* shingle,
  const SearchColumnInfo& column_info, irs::ByPhraseOptions& options,
  std::string_view label, std::string_view hint,
  duckdb::ClientContext& context) {
  if (!shingle) {
    if (options.size() > 1) {
      CheckTokens(column_info, context, options, false, label, hint);
    }
    return std::nullopt;
  }
  if (auto term = irs::ShingleTerm(*shingle, options)) {
    return term;
  }
  PlanShingles(*shingle, column_info, options, label, context);
  return std::nullopt;
}

void EmitPhrase(BoolTarget parent, const FilterContext& ctx,
                const SearchColumnInfo& column_info,
                irs::ByPhraseOptions&& options, std::string_view label,
                std::string_view hint) {
  options.CheckWidth();
  if (auto term = PlanPhrase(QueryShingle(ctx, column_info), column_info,
                             options, label, hint, ctx.client_context)) {
    AddTerm(MaybeNegated(parent, ctx, column_info), column_info.field_id,
            TextOf(column_info), *term, ctx.boost);
    return;
  }
  AddPhrase(parent, ctx, column_info, std::move(options));
}

}  // namespace

bool MatchesPhrases(const SearchColumnInfo& column_info) {
  return HasPositions(column_info) ||
         (column_info.tokenizer.analyzer.get_deleter().pool &&
          irs::field_limits::valid(column_info.text) &&
          column_info.layout != irs::DictLayout::JsonList);
}

irs::analysis::Tokenizer& PhraseAnalyzer(const FilterContext& ctx,
                                         const SearchColumnInfo& column_info) {
  auto* shingle = QueryShingle(ctx, column_info);
  return shingle ? shingle->Base() : ctx.tokenizer;
}

void PlanPhrases(irs::Filter& root, duckdb::ClientContext& context,
                 absl::FunctionRef<PhraseField(irs::field_id)> field_of) {
  root.VisitChildren([&](irs::Filter::ptr& child, bool) {
    if (child->type() != irs::Type<irs::ByPhrase>::id()) {
      PlanPhrases(*child, context, field_of);
      return;
    }
    auto& phrase = irs::utils::downCast<irs::ByPhrase>(*child);
    const auto [column_info, shingle] = field_of(phrase.field_id());
    auto& options = *phrase.mutable_options();
    if (!column_info || options.empty()) {
      return;
    }
    irs::Filter::ptr lowered;
    if (auto term = PlanPhrase(shingle, *column_info, options, "to_tsquery",
                               "or search for single words", context)) {
      lowered =
        irs::PartFilter(phrase.field_id(), phrase.dict(),
                        irs::ByTermOptions{.term = std::move(*term)}, true);
    } else if (options.size() == 1 && options.word_separator().empty()) {
      lowered = irs::PartFilter(phrase.field_id(), phrase.dict(),
                                options.begin()->part, true);
    } else {
      return;
    }
    lowered->SetBoost(phrase.GetBoost());
    if (const auto* scorer = phrase.GetScorer()) {
      lowered->SetScorer(scorer);
    }
    child = std::move(lowered);
  });
}

namespace {

void AppendPhraseArgs(irs::ByPhraseOptions& options, const FilterContext& ctx,
                      const SearchColumnInfo& column_info,
                      const duckdb::BoundFunctionExpression& func,
                      PhraseGap first, std::string_view hint) {
  auto& analyzer = PhraseAnalyzer(ctx, column_info);
  irs::ValueAnalyzer value_analyzer;
  PositionedTokens tokens{analyzer.Traits()};
  for (const auto& name : func.Function().GetNamedArguments()) {
    if (name != "slop" && name != "maxwidth") {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ts_phrase has no argument named ", name.GetIdentifierName()),
        ERR_HINT(hint));
    }
  }
  std::optional<PhraseGap> pending_gap;
  bool appended = false;
  for (size_t i = 0; i < PositionalArgumentCount(func); ++i) {
    const auto& child = *func.GetChildren()[i];
    const auto* const_val = TryGetConstant(child);
    if (!const_val) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ts_phrase argument ", i, " must be a constant"),
                      ERR_HINT(hint));
    }
    if (const_val->type().id() == duckdb::LogicalTypeId::VARCHAR ||
        const_val->type().id() == duckdb::LogicalTypeId::BLOB) {
      value_analyzer.Analyze(
        analyzer, const_val->GetValueUnsafe<duckdb::string_t>(), tokens);
      if (!tokens.terms().empty()) {
        AppendTokenSlots(
          options, tokens,
          pending_gap.value_or(appended ? PhraseGap{1, 1} : first));
        pending_gap.reset();
        appended = true;
      }
      continue;
    }
    if (!appended) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ts_phrase gap at argument ", i,
                              " must be preceded by a text pattern"),
                      ERR_HINT(hint));
    }
    if (pending_gap) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ts_phrase has consecutive gaps at argument ", i),
                      ERR_HINT(hint));
    }
    pending_gap = ParsePhraseGap(*const_val, "ts_phrase", hint, i);
  }
  if (pending_gap) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_phrase ends with a gap; a text pattern must follow each gap"),
      ERR_HINT(hint));
  }
  if (!appended) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_phrase text arguments produced no searchable terms"),
      ERR_HINT("All ts_phrase text arguments tokenised to nothing (e.g. "
               "all-stopword input). Provide at least one searchable term."));
  }
}

}  // namespace

void FromPhrase(BoolTarget filter, const FilterContext& ctx,
                const SearchColumnInfo& column_info,
                const duckdb::BoundFunctionExpression& func) {
  static constexpr std::string_view kSyntaxHint =
    "Example: ts_phrase('quick brown fox') or ts_phrase('a', 1, 'b', "
    "slop := 2). INTEGER / INTEGER[] gap allowed between text args; "
    "`slop := N` is a non-negative budget for position rearrangements "
    "(incompatible with interval gaps); `maxwidth := W` keeps the whole "
    "match within W positions.";
  SDB_ASSERT(!func.GetChildren().empty());

  if (column_info.logical_type.id() != duckdb::LogicalTypeId::VARCHAR &&
      column_info.logical_type.id() != duckdb::LogicalTypeId::BLOB) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ts_phrase field is not VARCHAR"),
                    ERR_HINT(kSyntaxHint));
  }

  std::optional<int64_t> arg_slop;
  if (const auto* named = NamedArgument(func, "slop")) {
    int64_t slop_raw = 0;
    GetIntArg(*named, slop_raw, {"ts_phrase slop", kSyntaxHint});
    if (slop_raw < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ts_phrase slop must be >= 0, got ", slop_raw),
                      ERR_HINT(kSyntaxHint));
    }
    if (slop_raw > irs::ByPhraseOptions::kMaxSlop) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ts_phrase slop too large: ", slop_raw, " (at most ",
                irs::ByPhraseOptions::kMaxSlop, ")"),
        ERR_HINT(kSyntaxHint));
    }
    arg_slop = slop_raw;
  }
  std::optional<irs::PosAttr::value_t> max_width;
  if (const auto* named = NamedArgument(func, "maxwidth")) {
    int64_t width = 0;
    GetIntArg(*named, width, {"ts_phrase maxwidth", kSyntaxHint});
    if (width < 1 || width > irs::pos_limits::max()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ts_phrase maxwidth must be between 1 and ",
                              irs::pos_limits::max(), ", got ", width),
                      ERR_HINT(kSyntaxHint));
    }
    max_width = static_cast<irs::PosAttr::value_t>(width);
  }
  if (arg_slop && ctx.slop > 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("slop specified more than once"),
                    ERR_HINT("Use either the `slop := N` argument or "
                             "`::slop(N)`, not both."));
  }

  irs::ByPhraseOptions options;
  AppendPhraseArgs(options, ctx, column_info, func, PhraseGap{1, 1},
                   kSyntaxHint);

  const auto slop =
    arg_slop ? static_cast<irs::PosAttr::value_t>(*arg_slop) : ctx.slop;
  if (slop > 0 && options.HasIntervals()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("slop is incompatible with interval gaps ([min, max])"),
      ERR_HINT("Use exact gaps (single INTEGER) with slop, or drop it."));
  }
  options.set_slop(slop);
  if (max_width) {
    if (slop > 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ts_phrase maxwidth can't be combined with slop"),
        ERR_HINT("Use either `maxwidth := W` or slop, not both."));
    }
    if (const auto least = options.LeastWidth(); *max_width < least) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ts_phrase maxwidth ", *max_width,
                " is narrower than the phrase, which spans at least ", least,
                " positions"),
        ERR_HINT("Positions are counted after analysis: a removed stop word "
                 "takes none, and a word split into several tokens takes one "
                 "per token."));
    }
    options.LimitWidth(*max_width);
  }
  EmitPhrase(filter, ctx, column_info, std::move(options), "ts_phrase",
             "or query with a single-term ts_phrase / ts_like");
}

namespace {

void EmitPhraseTokens(irs::ByPhraseOptions& options, const FilterContext& ctx,
                      const SearchColumnInfo& column_info,
                      std::string_view text, PhraseGap base_gap) {
  auto& analyzer = PhraseAnalyzer(ctx, column_info);
  irs::ValueAnalyzer value_analyzer;
  PositionedTokens tokens{analyzer.Traits()};
  if (!value_analyzer.Analyze(analyzer, duckdb::string_t::Unsafe(text),
                              tokens)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ts_phrase failed to analyse '", text, "'"),
                    ERR_HINT("The column's analyzer rejected the input text."));
  }
  AppendTokenSlots(options, tokens, base_gap);
  if (tokens.terms().empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_phrase('", text, "') produced no tokens after analysis"),
      ERR_HINT("All tokens were stripped (e.g. all-stopword input). Provide "
               "at least one searchable term."));
  }
}

}  // namespace

void BuildFtsPhrase(BoolTarget parent, const FilterContext& ctx,
                    const SearchColumnInfo& column_info,
                    std::string_view text) {
  if (column_info.logical_type.id() != duckdb::LogicalTypeId::VARCHAR &&
      column_info.logical_type.id() != duckdb::LogicalTypeId::BLOB) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ts_phrase field is not VARCHAR"));
  }
  irs::ByPhraseOptions options;
  EmitPhraseTokens(options, ctx, column_info, text, PhraseGap{});
  EmitPhrase(parent, ctx, column_info, std::move(options), "ts_phrase",
             "or query with a single-term ts_phrase / ts_like");
}

PhraseGap ParsePhraseSeqGap(const duckdb::Expression& expr) {
  static constexpr std::string_view kHint =
    "Use a literal INTEGER (e.g. ts_phrase('a') ## 1 ## 'b') or a "
    "2-element INTEGER[] interval.";
  const auto& unwrapped = UnwrapTSQueryCast(expr);
  const auto* val = TryGetConstant(unwrapped);
  if (!val) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("## gap must be a constant"), ERR_HINT(kHint));
  }
  return ParsePhraseGap(*val, "##", kHint);
}

namespace {

PhraseGap ParseTsqueryPhraseDistance(const duckdb::Expression& expr) {
  static constexpr std::string_view kHint =
    "Use a literal positive INTEGER (e.g. tsquery_phrase(q1, q2, 3)). "
    "Distance follows PG semantics: 1 = adjacent.";
  const auto& unwrapped = UnwrapTSQueryCast(expr);
  const auto* val = TryGetConstant(unwrapped);
  if (!val) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("tsquery_phrase distance must be a constant"),
                    ERR_HINT(kHint));
  }
  const auto id = val->type().id();
  if (id == duckdb::LogicalTypeId::LIST || id == duckdb::LogicalTypeId::ARRAY) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("tsquery_phrase distance must be a scalar INTEGER, got "
              "LIST/ARRAY"),
      ERR_HINT(kHint));
  }
  std::optional<duckdb::Value> out;
  if (!val->IsNull() && val->type().IsNumeric()) {
    out = val->DefaultTryCastAs(duckdb::LogicalType::BIGINT,
                                /*error_message=*/nullptr, /*strict=*/true);
  }
  if (!out) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("tsquery_phrase distance must be a non-null integer, got ",
              val->ToString(), " of type ", val->type().ToString()),
      ERR_HINT(kHint));
  }
  const auto raw = out->GetValue<int64_t>();
  if (raw < 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("tsquery_phrase distance must be >= 1, got ", raw),
                    ERR_HINT(kHint));
  }
  if (raw > kMaxDistance) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("tsquery_phrase distance too large: ", raw,
                            " (at most ", kMaxDistance, ")"),
                    ERR_HINT(kHint));
  }
  return {.min = static_cast<size_t>(raw), .max = static_cast<size_t>(raw)};
}

bool IsPhraseSeqGapType(const duckdb::Expression& expr) {
  const auto& type = expr.GetReturnType();
  const auto id = type.id();
  return type.IsNumeric() || id == duckdb::LogicalTypeId::LIST ||
         id == duckdb::LogicalTypeId::ARRAY;
}

bool IsPhraseSeqNode(const duckdb::Expression& expr) {
  const auto& unwrapped = UnwrapTSQueryCast(expr);
  if (unwrapped.GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  const auto& f =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(unwrapped);
  const auto& f_name = f.Function().GetName().GetIdentifierName();
  return f_name == kTSQueryPhraseSeq || f_name == kTsqueryPhrase;
}

}  // namespace

void AttachPart(PhraseSeq& seq, const duckdb::Expression& next) {
  if (IsPhraseSeqNode(next)) {
    PhraseSeq sub;
    FlattenPhraseSeq(next, sub);
    if (sub.parts.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("## produced no parts"),
        ERR_HINT("Each side of `##` must contribute at least one phrase "
                 "part."));
    }
    irs::containers::ReserveMore(seq.parts, sub.parts.size());
    for (size_t i = 0; i < sub.parts.size(); ++i) {
      if (!seq.parts.empty() && i == 0) {
        seq.gaps.push_back(seq.pending.value_or(PhraseGap{1, 1}));
        seq.pending.reset();
      } else if (i > 0) {
        seq.gaps.push_back(sub.gaps[i - 1]);
      }
      seq.parts.push_back(sub.parts[i]);
    }
    seq.pending = sub.pending;
    return;
  }
  if (!seq.parts.empty()) {
    seq.gaps.push_back(seq.pending.value_or(PhraseGap{1, 1}));
    seq.pending.reset();
  }
  seq.parts.push_back(&next);
}

void FlattenPhraseSeq(const duckdb::Expression& expr, PhraseSeq& seq) {
  const auto& unwrapped = UnwrapTSQueryCast(expr);
  if (!IsPhraseSeqNode(unwrapped)) {
    if (IsPhraseSeqGapType(unwrapped)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("## gap must appear between two phrase parts"),
        ERR_HINT("Example: ts_phrase('a') ## 1 ## 'b'. A gap (INTEGER or "
                 "INTEGER[]) is only valid between TSQUERY parts."));
    }
    seq.parts.push_back(&unwrapped);
    return;
  }
  const auto& func =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(unwrapped);
  if (func.Function().GetName().GetIdentifierName() == kTsqueryPhrase) {
    SDB_ASSERT(func.GetChildren().size() == 2 ||
               func.GetChildren().size() == 3);
    FlattenPhraseSeq(*func.GetChildren()[0], seq);
    if (func.GetChildren().size() == 3) {
      if (seq.pending) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("tsquery_phrase distance follows a pending phrase gap"),
          ERR_HINT("A `##` gap must be followed by a part, not by another "
                   "tsquery_phrase distance."));
      }
      seq.pending = ParseTsqueryPhraseDistance(*func.GetChildren()[2]);
    }
    AttachPart(seq, *func.GetChildren()[1]);
    return;
  }
  SDB_ASSERT(func.Function().GetName().GetIdentifierName() ==
             kTSQueryPhraseSeq);
  SDB_ASSERT(func.GetChildren().size() == 2);
  FlattenPhraseSeq(*func.GetChildren()[0], seq);
  const auto& right = *func.GetChildren()[1];
  if (IsPhraseSeqGapType(right)) {
    if (seq.pending) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("## gap must be followed by a phrase part"),
        ERR_HINT("Consecutive gaps are not allowed; place a TSQUERY part "
                 "between them."));
    }
    seq.pending = ParsePhraseSeqGap(right);
    return;
  }
  AttachPart(seq, right);
}

// Emits the flattened phrase sequence as an irs::ByPhrase under `parent`.
void EmitPhraseSeq(BoolTarget parent, const FilterContext& ctx,
                   const SearchColumnInfo& column_info, const PhraseSeq& seq) {
  static constexpr std::string_view kSyntaxHint =
    "Example: ts_phrase('hello') ## 1 ## 'world'. Gap is optional "
    "INTEGER / INTEGER[].";
  if (seq.parts.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("## phrase has no parts"), ERR_HINT(kSyntaxHint));
  }
  if (seq.pending) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("## trailing gap must be followed by a phrase "
                            "part"),
                    ERR_HINT(kSyntaxHint));
  }
  if (column_info.logical_type.id() != duckdb::LogicalTypeId::VARCHAR &&
      column_info.logical_type.id() != duckdb::LogicalTypeId::BLOB) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("## field is not VARCHAR"), ERR_HINT(kSyntaxHint));
  }
  irs::ByPhraseOptions options;
  const auto reject_slop = [] {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("## part must not carry a slop modifier"),
                    ERR_HINT("Use ts_phrase(..., slop := N) or "
                             "ts_phrase(...)::slop(N) for a sloppy phrase."));
  };

  for (size_t i = 0; i < seq.parts.size(); ++i) {
    const auto& part_expr_ref = UnwrapTSQueryCast(*seq.parts[i]);
    if (duckdb::BoundCastExpression::IsCast(part_expr_ref) &&
        TryGetSlopModifier(part_expr_ref.GetReturnType())) {
      reject_slop();
    }
    if (duckdb::BoundCastExpression::IsCast(part_expr_ref) &&
        (TryGetBoostModifier(part_expr_ref.GetReturnType()) ||
         !TryGetTokenizerModifier(part_expr_ref.GetReturnType()).empty())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("## part must not carry boost or tokenize modifiers"),
        ERR_HINT(kSyntaxHint));
    }
    const PhraseGap gap = i > 0 ? seq.gaps[i - 1] : PhraseGap{};

    TSQueryOp leaf_op = TSQueryOp::Term;
    const duckdb::BoundFunctionExpression* f = nullptr;
    std::string bare_text;
    std::unique_ptr<duckdb::Expression> structured;
    const duckdb::Expression* part = &part_expr_ref;
    if (part->GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONSTANT) {
      const auto& val =
        irs::utils::downCast<duckdb::BoundConstantExpression>(*part).GetValue();
      if (auto parts = TryGetTSQueryParts(val)) {
        if (parts->boost != irs::kNoBoost || !parts->tokenizer.empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("## part must not carry boost or tokenize modifiers"),
            ERR_HINT(kSyntaxHint));
        }
        structured =
          TryParseStructuredTSQueryText(parts->text, ctx.client_context);
        if (structured && UnwrapTSQueryCast(*structured).GetExpressionClass() ==
                            duckdb::ExpressionClass::BOUND_FUNCTION) {
          part = &UnwrapTSQueryCast(*structured);
        } else {
          bare_text = std::move(parts->text);
        }
      } else if (!val.IsNull() &&
                 (val.type().id() == duckdb::LogicalTypeId::VARCHAR ||
                  val.type().id() == duckdb::LogicalTypeId::BLOB)) {
        bare_text = duckdb::StringValue::Get(val);
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("## part must be a VARCHAR constant"),
                        ERR_HINT(kSyntaxHint));
      }
    }
    if (part->GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
      f = &irs::utils::downCast<duckdb::BoundFunctionExpression>(*part);
      leaf_op =
        ClassifyTSQueryFunction(f->Function().GetName().GetIdentifierName());
    } else if (part->GetExpressionClass() !=
               duckdb::ExpressionClass::BOUND_CONSTANT) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("## part expression class: ",
                              static_cast<int>(part->GetExpressionClass())),
                      ERR_HINT(kSyntaxHint));
    }

    auto get_text_arg = [&] {
      std::string out;
      if (f->GetChildren().size() != 1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("## ", f->Function().GetName().GetIdentifierName(),
                  " phrase part expects 1 argument, got ",
                  f->GetChildren().size()),
          ERR_HINT(kSyntaxHint));
      }
      GetVarcharArg(*f->GetChildren()[0], out,
                    {"## phrase part text", kSyntaxHint});
      return out;
    };

    switch (leaf_op) {
      case TSQueryOp::Term:
        SDB_ASSERT(!f);
        EmitPhraseTokens(options, ctx, column_info, bare_text, gap);
        break;
      case TSQueryOp::Prefix: {
        auto text = get_text_arg();
        options.push_back<irs::ByPrefixOptions>(gap.min, gap.max)
          .term.assign(irs::ViewCast<irs::byte_type>(std::string_view{text}));
      } break;
      case TSQueryOp::Like: {
        auto text = get_text_arg();
        CheckLikePattern(text);
        options.push_back<irs::ByWildcardOptions>(gap.min, gap.max) =
          irs::ByWildcardOptions{
            irs::ViewCast<irs::byte_type>(std::string_view{text}),
            ComparesBytes(column_info, *f)};
      } break;
      case TSQueryOp::Regexp: {
        auto args = ParseRegexpArgs(*f);
        options.push_back<irs::ByRegexpOptions>(gap.min, gap.max) =
          irs::ByRegexpOptions{
            irs::ViewCast<irs::byte_type>(std::string_view{args.pattern}),
            args.syntax, ComparesBytes(column_info, *f)};
      } break;
      case TSQueryOp::Fuzzy: {
        auto args = ParseLevenshteinArgs(*f, column_info);
        FillByEditDistanceOptions(
          args, options.push_back<irs::ByEditDistanceOptions>(gap.min, gap.max),
          column_info.levenshtein_max_terms.value_or(
            ctx.levenshtein_max_terms));
      } break;
      case TSQueryOp::Phrase: {
        if (NamedArgument(*f, "slop")) {
          reject_slop();
        }
        if (NamedArgument(*f, "maxwidth")) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("## part must not carry maxwidth"),
            ERR_HINT("A width bounds a whole phrase: write it as one "
                     "ts_phrase(..., maxwidth := W)."));
        }
        AppendPhraseArgs(options, ctx, column_info, *f, gap, kSyntaxHint);
      } break;
      case TSQueryOp::Any: {
        // ts_any as a phrase part -> TermSetOptions slot with the
        // listed terms as alternatives at this phrase position. Only
        // `ts_any([list])` and `ts_any([list], 1)` are accepted:
        // iresearch's phrase filter ignores min_match for a
        // TermSetOptions slot (a single position holds at most one
        // token, so min_match > 1 is unsatisfiable).
        std::vector<const duckdb::Expression*> sub_args;
        std::vector<std::unique_ptr<duckdb::Expression>> sub_synth;
        uint32_t sub_min_match = 0;
        ExtractAnyAllOfArgs(*f, true, sub_args, sub_synth, sub_min_match);
        if (sub_min_match > 1) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("## ts_any phrase part requires min_match=1 (got ",
                    sub_min_match,
                    "); a phrase position can match only "
                    "one token"),
            ERR_HINT("Drop the min_match argument or set it to 1."));
        }
        auto& terms_opts =
          options.push_back<irs::TermSetOptions>(gap.min, gap.max);
        auto& analyzer = PhraseAnalyzer(ctx, column_info);
        irs::ValueAnalyzer value_analyzer;
        PositionedTokens tokens{analyzer.Traits()};
        for (const auto* arg : sub_args) {
          std::string term_text;
          GetVarcharArg(UnwrapTSQueryCast(*arg), term_text,
                        {"## ts_any phrase part term", kSyntaxHint});
          value_analyzer.Analyze(analyzer, duckdb::string_t::Unsafe(term_text),
                                 tokens);
          const auto pos = tokens.pos();
          if (!absl::c_all_of(pos, [&](auto p) { return p == pos.front(); })) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
              ERR_MSG("## ts_any phrase part term '", term_text,
                      "' spans several positions"),
              ERR_HINT("A phrase position holds one token; use ts_phrase "
                       "for a run of words."));
          }
          for (const auto& term : tokens.terms()) {
            terms_opts.terms.emplace(term.AsBytesView());
          }
        }
        if (terms_opts.terms.empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("## ts_any phrase part produced no tokens after analysis"),
            ERR_HINT("All its terms were stripped (e.g. stopwords). Provide at "
                     "least one searchable term."));
        }
      } break;
      case TSQueryOp::All:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("## ts_all phrase part is not supported (a phrase position "
                  "can match only one token; use ts_any instead)"),
          ERR_HINT(kSyntaxHint));
      case TSQueryOp::Between: {
        auto args = ParseRangeArgs(*f);
        if ((args.min &&
             args.min->type().id() != duckdb::LogicalTypeId::VARCHAR &&
             args.min->type().id() != duckdb::LogicalTypeId::BLOB) ||
            (args.max &&
             args.max->type().id() != duckdb::LogicalTypeId::VARCHAR &&
             args.max->type().id() != duckdb::LogicalTypeId::BLOB)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("## ts_between phrase part requires VARCHAR bounds"),
            ERR_HINT("Phrase parts live on the analyzed VARCHAR field; "
                     "numeric / BOOLEAN ranges target other fields."));
        }
        FillByRangeOptionsVarchar(
          args, options.push_back<irs::ByRangeOptions>(gap.min, gap.max));
        break;
      }
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(
            "## part type not supported yet: ",
            f ? f->Function().GetName().GetIdentifierName() : "<bare-const>"),
          ERR_HINT("Supported phrase parts: bare 'word', ts_starts_with, "
                   "ts_like, ts_regexp, ts_levenshtein, ts_phrase, ts_any, "
                   "ts_between."));
    }
  }
  EmitPhrase(parent, ctx, column_info, std::move(options), "##",
             "or query with a single phrase part");
}

void FromTSQueryPhraseSeq(BoolTarget parent, const FilterContext& ctx,
                          const SearchColumnInfo& column_info,
                          const duckdb::BoundFunctionExpression& func) {
  PhraseSeq seq;
  FlattenPhraseSeq(func, seq);
  EmitPhraseSeq(parent, ctx, column_info, seq);
}

}  // namespace sdb::connector
