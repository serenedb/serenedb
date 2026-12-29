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

#include <absl/algorithm/container.h>

#include <optional>
#include <span>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/tokenizers/shingle.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/parser/query_parser.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/string.hpp"
#include "server/function/search/ts_common.hpp"
#include "server/planner/expression/cast.hpp"

namespace sdb::connector {
namespace {

enum class WsTokKind {
  Word,
  Phrase,
  Or,
};

struct WsToken {
  WsTokKind kind;
  bool negated = false;
  std::string text;
};

std::vector<WsToken> LexWebsearch(std::string_view text) {
  std::vector<WsToken> out;
  size_t i = 0;
  const size_t n = text.size();
  while (i < n) {
    while (i < n && std::isspace(static_cast<unsigned char>(text[i]))) {
      ++i;
    }
    if (i >= n) {
      break;
    }

    bool neg = false;
    if (text[i] == '-') {
      neg = true;
      ++i;
      if (i >= n || std::isspace(static_cast<unsigned char>(text[i]))) {
        // lone '-' -- ignore
        continue;
      }
    }

    if (text[i] == '"') {
      ++i;
      size_t start = i;
      while (i < n && text[i] != '"') {
        ++i;
      }
      // Drop empty quoted segments (`""` or `-""`) -- they have no
      // searchable content and would otherwise reach BuildFtsPhrase
      // which rejects empty input.
      if (i > start) {
        out.push_back({
          .kind = WsTokKind::Phrase,
          .negated = neg,
          .text = std::string{text.substr(start, i - start)},
        });
      }
      if (i < n) {
        ++i;  // consume closing quote
      }
      continue;
    }

    size_t start = i;
    while (i < n && !std::isspace(static_cast<unsigned char>(text[i])) &&
           text[i] != '"') {
      ++i;
    }
    if (i == start) {
      // No characters consumed (shouldn't happen given the outer
      // whitespace skip + EOF check, but guards against future edits).
      continue;
    }
    std::string word{text.substr(start, i - start)};
    // `OR` keyword: case-insensitive, exactly 2 chars, and only when it
    // isn't negated (the user wrote `-OR` or similar).
    if (!neg && word.size() == 2 && (word[0] == 'o' || word[0] == 'O') &&
        (word[1] == 'r' || word[1] == 'R')) {
      out.push_back({.kind = WsTokKind::Or});
    } else {
      out.push_back({
        .kind = WsTokKind::Word,
        .negated = neg,
        .text = std::move(word),
      });
    }
  }
  return out;
}

// Groups OR-chained atoms. Stray OR tokens (at start / end / between
// other ORs) are silently dropped.
std::vector<std::vector<WsToken>> GroupWebsearch(
  std::span<const WsToken> tokens) {
  std::vector<std::vector<WsToken>> groups;
  size_t i = 0;
  while (i < tokens.size()) {
    if (tokens[i].kind == WsTokKind::Or) {
      ++i;
      continue;
    }
    std::vector<WsToken> group;
    group.push_back(tokens[i]);
    ++i;
    while (i + 1 < tokens.size() && tokens[i].kind == WsTokKind::Or &&
           tokens[i + 1].kind != WsTokKind::Or) {
      group.push_back(tokens[i + 1]);
      i += 2;
    }
    groups.push_back(std::move(group));
  }
  return groups;
}

void ParseWebsearchQuery(std::string_view text,
                         const SearchColumnInfo& column_info,
                         const FilterContext& ctx, BoolTarget parent) {
  const auto type = column_info.logical_type.id();
  const bool is_text = type == duckdb::LogicalTypeId::VARCHAR ||
                       type == duckdb::LogicalTypeId::BLOB;
  auto groups = GroupWebsearch(LexWebsearch(text));
  if (is_text) {
    const auto is_blank = [&](const WsToken& tok) {
      return !HasTokens(tok.kind == WsTokKind::Phrase
                          ? PhraseAnalyzer(ctx, column_info)
                          : ctx.tokenizer,
                        tok.text);
    };
    for (auto& group : groups) {
      std::erase_if(group, is_blank);
    }
    std::erase_if(groups, [](const auto& group) { return group.empty(); });
  }
  if (groups.empty()) {
    AddMaybeNegated<irs::Empty>(parent, ctx, column_info);
    return;
  }

  const bool word_phrases = is_text && MatchesPhrases(column_info);

  auto emit_atom = [&](const WsToken& tok, BoolTarget into,
                       const FilterContext& c) {
    auto ac = c;
    ac.negated = c.negated ^ tok.negated;
    if (tok.kind == WsTokKind::Phrase) {
      BuildFtsPhrase(into, ac, column_info, tok.text);
    } else if (word_phrases) {
      BuildFtsWord(into, ac, column_info, tok.text);
    } else {
      BuildFtsTokens(into, ac, column_info, tok.text, /*require_all=*/true);
    }
  };

  auto emit_group = [&](std::span<const WsToken> group, BoolTarget into,
                        const FilterContext& c) {
    if (group.size() == 1) {
      emit_atom(group[0], into, c);
      return;
    }
    const auto or_group =
      AddGroup(MaybeNegated(into, c, column_info), irs::Occur::Should);
    or_group.node->SetBoost(c.boost);
    auto inner = c;
    inner.negated = false;
    inner.boost = irs::kNoBoost;
    for (const auto& tok : group) {
      emit_atom(tok, or_group, inner);
    }
    SetMinMatch(*or_group.node, 1);
  };

  if (groups.size() == 1) {
    emit_group(groups[0], parent, ctx);
    return;
  }

  const auto and_group =
    AddGroup(MaybeNegated(parent, ctx, column_info), irs::Occur::Must);
  and_group.node->SetBoost(ctx.boost);
  auto inner = ctx;
  inner.negated = false;
  inner.boost = irs::kNoBoost;
  for (const auto& group : groups) {
    emit_group(group, and_group, inner);
  }
}

}  // namespace

void FromPlainToTsquery(BoolTarget parent, const FilterContext& ctx,
                        const SearchColumnInfo& column_info,
                        const duckdb::BoundFunctionExpression& func) {
  static constexpr std::string_view kSyntaxHint =
    "Example: plainto_tsquery('quick fox'). AND-semantics over tokens.";
  SDB_ASSERT(func.GetChildren().size() == 1);
  std::string text;
  GetVarcharArg(*func.GetChildren()[0], text,
                {"plainto_tsquery text", kSyntaxHint});
  BuildFtsTokens(parent, ctx, column_info, text, /*require_all=*/true);
}

// websearch_to_tsquery(text): PG-style web-search syntax (quoted
// phrases, OR keyword, leading `-` for NOT).
void FromWebsearchToTsquery(BoolTarget parent, const FilterContext& ctx,
                            const SearchColumnInfo& column_info,
                            const duckdb::BoundFunctionExpression& func) {
  static constexpr std::string_view kSyntaxHint =
    "Example: websearch_to_tsquery('\"quick fox\" -slow OR fast').";
  SDB_ASSERT(func.GetChildren().size() == 1);
  std::string text;
  GetVarcharArg(*func.GetChildren()[0], text,
                {"websearch_to_tsquery text", kSyntaxHint});
  ParseWebsearchQuery(text, column_info, ctx, parent);
}

// tsquery_phrase(q1, q2 [, distance]): function form of `##`, PG
// semantics (distance = lexemes apart, N=1 = adjacent). Same shape as
// the `##` walker: flatten + emit.
void FromTsqueryPhrase(BoolTarget parent, const FilterContext& ctx,
                       const SearchColumnInfo& column_info,
                       const duckdb::BoundFunctionExpression& func) {
  PhraseSeq seq;
  FlattenPhraseSeq(func, seq);
  EmitPhraseSeq(parent, ctx, column_info, seq);
}

class IndexFields final : public irs::ParserContext::FieldProvider {
 public:
  explicit IndexFields(const FieldSetGetter& fields) : _fields{&fields} {}

  bool Resolve(std::string_view name,
               irs::ParserContext::Field& out) const final {
    auto info = (*_fields)(name);
    if (!info) {
      return false;
    }
    RequireWords(*info);
    auto* shingle = ShingleOf(*info);
    out = {
      .id = info->field_id,
      .bytes = TermsAreBytes(*info),
      .dict = TextOf(*info),
      .tokenizer = shingle ? &shingle->Base() : info->tokenizer.analyzer.get()};
    _held.push_back(std::move(*info));
    return true;
  }

  const SearchColumnInfo* Find(irs::field_id field) const {
    const auto it = absl::c_find_if(_held, [&](const SearchColumnInfo& info) {
      return info.field_id == field;
    });
    return it == _held.end() ? nullptr : &*it;
  }

 private:
  const FieldSetGetter* _fields;
  mutable std::vector<SearchColumnInfo> _held;
};

bool MatchesWithoutTokens(const irs::Filter& filter) {
  if (filter.type() == irs::Type<irs::All>::id()) {
    return true;
  }
  if (filter.type() != irs::Type<irs::BooleanFilter>::id()) {
    return false;
  }
  const auto& node = irs::utils::downCast<irs::BooleanFilter>(filter);
  const auto matching = [&](irs::Occur occur) {
    return static_cast<size_t>(absl::c_count_if(
      node.Filters(occur),
      [](const auto& child) { return child && MatchesWithoutTokens(*child); }));
  };
  return matching(irs::Occur::Must) == node.Size(irs::Occur::Must) &&
         matching(irs::Occur::Should) >= node.MinShouldMatch();
}

void FromToTsquery(BoolTarget parent, const FilterContext& ctx,
                   const SearchColumnInfo& column_info,
                   const duckdb::BoundFunctionExpression& func) {
  static constexpr std::string_view kSyntaxHint =
    "Example: to_tsquery('foo AND bar*'). Lucene syntax: "
    "AND/OR/NOT, +/-, prefix/wildcard/regex, ranges, ^N, ~N, prefix*~N. A "
    "field prefix "
    "(name:term) needs a whole-index operand: tableoid @@ to_tsquery(...).";
  SDB_ASSERT(func.GetChildren().size() == 1);
  std::string text;
  GetVarcharArg(*func.GetChildren()[0], text, {"to_tsquery text", kSyntaxHint});
  auto& root = AddMaybeNegated<irs::BooleanFilter>(parent, ctx, column_info);
  root.SetBoost(ctx.boost);
  irs::ParserContext parser_ctx{root, column_info.field_id, TextOf(column_info),
                                PhraseAnalyzer(ctx, column_info)};
  std::optional<IndexFields> provider;
  if (column_info.index_fields) {
    provider.emplace(*column_info.index_fields);
    parser_ctx.fields = &*provider;
  } else {
    parser_ctx.default_bytes = TermsAreBytes(column_info);
  }
  parser_ctx.fuzzy_max_terms =
    column_info.levenshtein_max_terms.value_or(ctx.levenshtein_max_terms);
  if (!irs::ParseQuery(parser_ctx, text)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("to_tsquery parse error: ", parser_ctx.error_message),
      ERR_HINT(kSyntaxHint));
  }
  if (column_info.nullable && !column_info.index_fields &&
      MatchesWithoutTokens(root)) {
    AddNullMarkers({&root, irs::Occur::MustNot}, NullMarkerOf(column_info));
  }
  PlanPhrases(root, ctx.client_context, [&](irs::field_id field) {
    if (field == parser_ctx.default_field_id) {
      return PhraseField{.info = &column_info,
                         .shingle = QueryShingle(ctx, column_info)};
    }
    const auto* info = provider ? provider->Find(field) : nullptr;
    return PhraseField{.info = info,
                       .shingle = info ? ShingleOf(*info) : nullptr};
  });
}

}  // namespace sdb::connector
