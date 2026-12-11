////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2024 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Valery Mironov
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/search/filters/wildcard_ngram_filter.hpp"

#include <absl/base/internal/endian.h>
#include <simdutf.h>

#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <utf8proc_wrapper.hpp>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/wildcard_tokenizer.hpp"
#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/segment_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/collectors.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/filters/phrase_filter.hpp"
#include "iresearch/search/filters/prefix_filter.hpp"
#include "iresearch/search/filters/term_filter.hpp"
#include "iresearch/search/queries/approx_query.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/utils/bytes_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/utf8_utils.hpp"
#include "iresearch/utils/wildcard_utils.hpp"

namespace irs {
namespace {

constexpr auto kBoundary = analysis::WildcardTokenizer::kBoundary;

ByPhrase MakePhraseFilter(irs::field_id field, DictRef dict,
                          const ByPhraseOptions& part) {
  ByPhrase phrase;
  *phrase.mutable_field_id() = field;
  *phrase.mutable_dict() = dict;
  *phrase.mutable_options() = part;
  return phrase;
}

QueryBuilder::ptr Wrap(const SegmentView& segment, const PrepareContext& ctx,
                       score_t boost,
                       const std::shared_ptr<const re2::RE2>& matcher,
                       field_id store_field_id, QueryBuilder::ptr&& approx) {
  if (!approx || QueryBuilder::IsEmpty(*approx)) {
    return QueryBuilder::Empty();
  }
  if (!matcher || !field_limits::valid(store_field_id)) {
    auto query = memory::make_tracked<ApproxQuery>(ctx.memory, segment,
                                                   std::move(approx), boost);
    query->SetStats(ctx.Record());
    return query;
  }
  if (!segment.Column(store_field_id)) {
    return QueryBuilder::Empty();
  }
  auto query = memory::make_tracked<WildcardNGramQuery>(
    ctx.memory, segment, matcher, std::move(approx), store_field_id, boost);
  query->SetStats(ctx.Record());
  return query;
}

ByPhraseOptions SplitGrams(analysis::Tokenizer& ngram,
                           ValueAnalyzer& value_analyzer, ValueTokens<>& tokens,
                           std::string_view value) {
  ByPhraseOptions part;
  if (!value_analyzer.Analyze(ngram, duckdb::string_t::Unsafe(value), tokens)) {
    return part;
  }
  for (const auto& token : tokens.terms()) {
    part.push_back<ByTermOptions>(ByTermOptions{bstring{token.AsBytesView()}});
  }
  return part;
}

size_t SymbolCount(bytes_view literal, bool bytes) {
  return bytes ? literal.size() : utf8_utils::Length(literal);
}

struct Literal {
  bytes_view bytes;
  bool begin = false;
  bool end = false;
};

ByPhraseOptions LiteralGrams(analysis::NGramTokenizer& ngram,
                             ValueAnalyzer& value_analyzer,
                             ValueTokens<>& tokens, Literal literal,
                             bool bytes) {
  SDB_ASSERT(!literal.bytes.empty());
  if (SymbolCount(literal.bytes, bytes) >= ngram.min_gram()) {
    return SplitGrams(ngram, value_analyzer, tokens,
                      ViewCast<char>(literal.bytes));
  }
  ByPhraseOptions part;
  if (literal.end && literal.bytes.size() > 1) {
    part.push_back<ByTermOptions>(ByTermOptions{bstring{literal.bytes}});
  } else {
    auto& prefix = part.push_back<ByPrefixOptions>();
    if (literal.bytes.size() > size_t{literal.begin} + size_t{literal.end}) {
      prefix.term = literal.bytes;
    }
  }
  return part;
}

Literal WholeCharacters(Literal literal) {
  const size_t head = literal.begin;
  auto body = literal.bytes.substr(
    head, literal.bytes.size() - head - size_t{literal.end});
  size_t cut = 0;
  while (cut != body.size() && duckdb::Utf8Proc::IsContinuation(body[cut])) {
    ++cut;
  }
  body.remove_prefix(cut);
  const auto* chars = reinterpret_cast<const char*>(body.data());
  const auto whole = simdutf::trim_partial_utf8(chars, body.size());
  if (!simdutf::validate_utf8(chars, whole)) {
    return {};
  }
  const bool begin = literal.begin && cut == 0;
  const bool end = literal.end && whole == body.size();
  const size_t from = begin ? 0 : head + cut;
  const size_t to = end ? literal.bytes.size() : head + cut + whole;
  return {literal.bytes.substr(from, to - from), begin, end};
}

bool SplitLiterals(const GramQuery& query, analysis::NGramTokenizer& ngram,
                   ValueAnalyzer& value_analyzer, ValueTokens<>& tokens,
                   bool has_pos, bool bytes,
                   std::vector<ByPhraseOptions>& grams) {
  if (query.kind == GramQuery::Kind::Literal) {
    Literal literal{query.literal, query.begin, query.end};
    if (!bytes) {
      literal = WholeCharacters(literal);
    }
    const auto& part = grams.emplace_back(
      literal.bytes.empty()
        ? ByPhraseOptions{}
        : LiteralGrams(ngram, value_analyzer, tokens, literal, bytes));
    return part.size() == 1 || has_pos;
  }
  bool exact = true;
  for (const auto& child : query.children) {
    exact &= SplitLiterals(child, ngram, value_analyzer, tokens, has_pos, bytes,
                           grams);
  }
  return exact;
}

class GramQueryPreparer {
 public:
  GramQueryPreparer(const ByWildcardNGram& filter, const SegmentView& segment,
                    const PrepareContext& ctx, const PrepareContext& sub_ctx)
    : _filter{filter},
      _segment{segment},
      _reader{segment.Field(filter.field_id(), filter.dict())},
      _ctx{ctx},
      _sub_ctx{sub_ctx} {}

  QueryBuilder::ptr Prepare(const GramQuery& query) {
    switch (query.kind) {
      case GramQuery::Kind::All:
        return MakeAllQuery(_segment, _sub_ctx, kNoBoost);
      case GramQuery::Kind::None:
        return QueryBuilder::Empty();
      case GramQuery::Kind::Literal:
        return PrepareLiteral(NextGrams());
      case GramQuery::Kind::And:
      case GramQuery::Kind::Or: {
        const bool any = query.kind == GramQuery::Kind::Or;
        auto builder = MakeBuilder(any ? 1 : 0);
        for (const auto& child : query.children) {
          if (!any && child.kind == GramQuery::Kind::Literal &&
              !_filter.options().has_pos) {
            const auto& grams = NextGrams();
            if (grams.size() > 1) {
              AddGrams(builder, grams);
            } else {
              builder.Add(PrepareLiteral(grams), Occur::Must);
            }
            continue;
          }
          builder.Add(Prepare(child), any ? Occur::Should : Occur::Must);
        }
        return builder.Finish();
      }
    }
    return QueryBuilder::Empty();
  }

 private:
  const ByPhraseOptions& NextGrams() {
    SDB_ASSERT(_next < _filter.options().grams.size());
    return _filter.options().grams[_next++];
  }

  QueryBuilder::ptr PrepareLiteral(const ByPhraseOptions& grams) {
    if (grams.empty()) {
      return MakeAllQuery(_segment, _sub_ctx, kNoBoost);
    }
    if (grams.size() == 1) {
      const auto& part = grams.begin()->part;
      if (const auto* prefix = std::get_if<ByPrefixOptions>(&part)) {
        return ByPrefix::PrepareSegment(_segment, _sub_ctx, _reader, *prefix);
      }
      return ByTerm::PrepareSegment(_segment, _sub_ctx, _reader,
                                    std::get<ByTermOptions>(part).term);
    }
    if (_filter.options().has_pos) {
      return MakePhraseFilter(_filter.field_id(), _filter.dict(), grams)
        .PrepareSegment(_segment, _sub_ctx);
    }
    auto builder = MakeBuilder(0);
    AddGrams(builder, grams);
    return builder.Finish();
  }

  void AddGrams(BooleanBuilder& builder, const ByPhraseOptions& grams) {
    for (const auto& gram : grams) {
      builder.Add(
        ByTerm::PrepareSegment(_segment, _sub_ctx, _reader,
                               std::get<ByTermOptions>(gram.part).term),
        Occur::Must);
    }
  }

  BooleanBuilder MakeBuilder(uint32_t min_should_match) const {
    return {
      _segment,         _ctx.memory,         min_should_match,
      _sub_ctx.boost,   ScoreMergeType::Sum, nullptr,
      _ctx.needs_terms,
    };
  }

  const ByWildcardNGram& _filter;
  const SegmentView& _segment;
  const TermReader* _reader;
  const PrepareContext& _ctx;
  const PrepareContext& _sub_ctx;
  size_t _next{0};
};

}  // namespace

bool MatchStoredTerms(const re2::RE2& matcher, bytes_view terms) {
  const auto* begin = terms.data();
  const auto* end = begin + terms.size();
  while (begin != end) {
    const auto size = vread<uint32_t>(begin);
    ++begin;
    if (matcher.Match(ViewCast<char>(bytes_view{begin, size}), 0, size,
                      re2::RE2::ANCHOR_BOTH, nullptr, 0)) {
      return true;
    }
    begin += size + 1;
  }
  return false;
}

std::unique_ptr<const re2::RE2> OwnedFullMatcher(const re2::RE2& shared) {
  if (shared.FullMatchWithoutEngine()) {
    return nullptr;
  }
  auto options = shared.options();
  options.set_thread_safe(false);
  return std::make_unique<const re2::RE2>(shared.pattern(), options);
}

PrepareCollector::ptr ByWildcardNGram::MakeCollectorImpl(const Scorer* scorer,
                                                         StatsArena& stats,
                                                         uint32_t) const {
  return std::make_unique<AllCollector>(scorer, stats);
}

QueryBuilder::ptr ByWildcardNGram::PrepareSegment(
  const SegmentView& segment, const PrepareContext& ctx) const {
  const auto& opts = options();
  auto sub_ctx = ctx;
  sub_ctx.Boost(GetBoost());
  sub_ctx.collector = nullptr;
  auto approx =
    GramQueryPreparer{*this, segment, ctx, sub_ctx}.Prepare(opts.query);
  return Wrap(segment, ctx, sub_ctx.boost, opts.matcher, opts.store_field_id,
              std::move(approx));
}

ByWildcardNGramOptions::ByWildcardNGramOptions(
  std::string_view like, analysis::WildcardTokenizer& analyzer,
  bool has_positions, bool bytes)
  : ByWildcardNGramOptions{
      ViewCast<byte_type>(std::string_view{LikeRegexp(like, false)}),
      RegexpSyntax::Perl, analyzer, has_positions, bytes} {}

ByWildcardNGramOptions::ByWildcardNGramOptions(
  bytes_view regexp, RegexpSyntax regexp_syntax,
  analysis::WildcardTokenizer& analyzer, bool has_positions, bool bytes)
  : pattern{regexp},
    syntax{regexp_syntax},
    has_pos{has_positions},
    bytes{bytes} {
  auto& ngram = analyzer.ngram();
  auto plan =
    ExtractGramQuery(regexp, syntax, ngram.min_gram(), kBoundary, {}, bytes);
  query = std::move(plan.query);
  if (query.kind == GramQuery::Kind::None) {
    return;
  }
  std::optional<analysis::NGramTokenizer> byte_ngram;
  if (analyzer.BinaryTerms()) {
    byte_ngram.emplace(analysis::NGramTokenizer::Options{
      ngram.min_gram(),
      ngram.max_gram(),
      false,
      analysis::NGramTokenizer::InputType::Binary,
      {},
      {},
    });
  }
  ValueAnalyzer value_analyzer;
  ValueTokens tokens;
  const bool decided =
    SplitLiterals(query, byte_ngram ? *byte_ngram : ngram, value_analyzer,
                  tokens, has_pos, analyzer.BinaryTerms(), grams) &&
    plan.exact;
  if (decided && !bytes && !analyzer.BinaryTerms()) {
    return;
  }
  auto options = RegexpOptions(syntax, bytes);
  options.set_valid_utf8(!bytes && !analyzer.BinaryTerms());
  auto re = std::make_shared<const re2::RE2>(ViewCast<char>(regexp), options);
  if (!re->ok()) {
    if (re->error_code() == re2::RE2::ErrorPatternTooLarge) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("pattern cannot be verified: ", re->error()));
    }
    query = {.kind = GramQuery::Kind::None};
    grams.clear();
    return;
  }
  matcher = std::move(re);
}

}  // namespace irs
