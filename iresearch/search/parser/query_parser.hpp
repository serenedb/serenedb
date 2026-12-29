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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <util/utf.h>

#include <algorithm>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/search/filters/all.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/levenshtein.hpp"
#include "iresearch/search/filters/ngram_similarity.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/search/filters/range.hpp"
#include "iresearch/search/filters/regexp.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/filters/wildcard.hpp"
#include "iresearch/utils/automaton/wildcard_pattern.hpp"
#include "iresearch/utils/distance/string/units.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_id.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/string/text_unit.hpp"

namespace irs {

enum class Conjunction {
  Or,
  And,
};
enum class Modifier {
  None,
  Required,
  Not,
};

struct ParserContext {
  struct Field {
    irs::field_id id{irs::field_limits::invalid()};
    bool bytes{false};
    irs::DictRef dict;
    irs::analysis::Tokenizer* tokenizer{nullptr};
  };

  class FieldProvider {
   public:
    virtual ~FieldProvider() = default;

    virtual bool Resolve(std::string_view name, Field& out) const = 0;
  };

  irs::field_id default_field_id{irs::field_limits::invalid()};
  irs::DictRef default_dict;
  bool default_bytes{false};
  bool has_gap{false};
  Modifier last_mod{Modifier::None};
  const FieldProvider* fields{nullptr};
  irs::BooleanFilter* current_root;
  irs::analysis::Tokenizer* tokenizer;
  irs::ValueAnalyzer value_analyzer;
  std::optional<irs::ValueTokens<irs::TokenLayout::TermsPos>> value_tokens;
  std::string error_message;
  size_t fuzzy_max_terms = 50;

  irs::ByPhrase* phrase{nullptr};
  irs::ByNGramSimilarity* ngram{nullptr};
  std::vector<std::string_view> fn_terms;
  std::string_view fn_other;
  size_t offs_min{0};
  size_t offs_max{0};

  ParserContext(irs::BooleanFilter& root, irs::field_id field_id,
                irs::DictRef dict, irs::analysis::Tokenizer& tokenizer)
    : default_field_id(field_id),
      default_dict(dict),
      current_root{&root},
      tokenizer{&tokenizer} {}

  // A clause is held back until the connector after it has been read, which
  // is what decides where it goes: `AND` makes both of the clauses it joins
  // required, and a clause reads as optional only if nothing said otherwise.
  // With three buckets that is the whole of it -- nothing is placed and then
  // moved.
  void AddClause(Conjunction conj) {
    Place(conj == Conjunction::And);
    _list = {.pending = _built_is_blank ? nullptr : std::move(_built),
             .pending_mod = last_mod,
             .pending_and = conj == Conjunction::And};
  }

  // The last clause of a list has no connector after it, so it is placed on
  // what came before it alone, and the node is closed.
  void EndClauseList() {
    Place(false);
    // With nothing required, the optional clauses are the query and one of
    // them must match; beside a required clause they only score. An excluded
    // clause requires nothing, so it does not turn the optional side into the
    // scoring one -- `a b -c` is still "a or b", less c.
    if (current_root->Size(irs::Occur::Should) != 0 &&
        current_root->Size(irs::Occur::Must) == 0) {
      current_root->SetMinShouldMatch(1);
    }
  }

  irs::Filter& AddTerm(std::string_view value) {
    const auto text = Unescape(value);
    const auto tokens = Tokens(text);
    if (tokens.size() > 1) {
      auto& several = Build<irs::BooleanFilter>();
      const auto pos = value_tokens->pos();
      const bool one_position = pos.front() == pos.back();
      if (one_position) {
        several.SetMergeType(irs::ScoreMergeType::Max);
      }
      for (size_t i = 0; i < tokens.size();) {
        size_t end = i + 1;
        while (end < tokens.size() && pos[end] == pos[i]) {
          ++end;
        }
        auto* node = &several;
        if (end - i > 1 && !one_position) {
          auto stacked = std::make_unique<irs::BooleanFilter>();
          stacked->SetMergeType(irs::ScoreMergeType::Max);
          node = stacked.get();
          several.Add(std::move(stacked), irs::Occur::Should);
        }
        for (size_t k = i; k < end; ++k) {
          AddTermTo(*node, irs::Occur::Should, tokens[k].AsBytesView());
        }
        if (node != &several) {
          SetThreshold(*node, 1);
        }
        i = end;
      }
      SetThreshold(several, 1);
      return several;
    }
    auto& f = Build<irs::ByTerm>();
    *f.mutable_field_id() = FieldId();
    *f.mutable_dict() = Dict();
    f.mutable_options()->term =
      tokens.empty() ? irs::bytes_view{text} : tokens.front().AsBytesView();
    _built_is_blank = tokens.empty() && FieldTokenizer();
    return f;
  }

  irs::ByRegexp& AddRegex(std::string_view value) {
    auto& f = Build<irs::ByRegexp>();
    *f.mutable_field_id() = FieldId();
    *f.mutable_dict() = Dict();
    f.mutable_options()->pattern = irs::ViewCast<irs::byte_type>(value);
    f.mutable_options()->bytes = Bytes();
    return f;
  }

  // A group is built apart from its parent, because which bucket it belongs
  // to is only known once the modifier before it has been read. The clause
  // the enclosing list was holding back waits with it.
  irs::BooleanFilter& BeginGroup() {
    _open.push_back({.outer = std::exchange(_list, {}),
                     .node = std::make_unique<irs::BooleanFilter>()});
    return *_open.back().node;
  }

  irs::Filter& EndGroup(irs::Filter* parent_root) {
    EndClauseList();
    auto& open = _open.back();
    _list = std::move(open.outer);
    auto& node = *open.node;
    _built = std::move(open.node);
    _built_is_blank = node.Empty();
    _open.pop_back();
    current_root = &irs::utils::downCast<irs::BooleanFilter>(*parent_root);
    return node;
  }

  bool CheckField(std::string_view name) {
    if (!fields) {
      error_message = "field prefixes need a whole-index operand";
      return false;
    }
    Field field;
    if (!fields->Resolve(name, field)) {
      error_message = absl::StrCat("unknown field '", name, "'");
      return false;
    }
    _list.field = field;
    return true;
  }

  Field CurrentField() const noexcept {
    if (irs::field_limits::valid(_list.field.id)) {
      return _list.field;
    }
    const auto groups = _open | std::views::reverse;
    const auto group = absl::c_find_if(groups, [](const OpenGroup& open) {
      return irs::field_limits::valid(open.outer.field.id);
    });
    return group == groups.end() ? Field{} : group->outer.field;
  }

  irs::field_id FieldId() {
    if (const auto field = CurrentField(); irs::field_limits::valid(field.id)) {
      return field.id;
    }
    if (!irs::field_limits::valid(default_field_id)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("every term must name a field: there is no default field"),
        ERR_HINT("Write field:term, e.g. title:foo OR body:bar."));
    }
    return default_field_id;
  }

  irs::DictRef Dict() const noexcept {
    const auto field = CurrentField();
    return irs::field_limits::valid(field.id) ? field.dict : default_dict;
  }

  bool Bytes() const noexcept {
    const auto field = CurrentField();
    return irs::field_limits::valid(field.id) ? field.bytes : default_bytes;
  }

  irs::TextUnit Unit() const noexcept {
    return Bytes() ? irs::TextUnit::Byte : irs::TextUnit::Character;
  }

  irs::analysis::Tokenizer* FieldTokenizer() const noexcept {
    const auto field = CurrentField();
    return irs::field_limits::valid(field.id) ? field.tokenizer : tokenizer;
  }

  void BeginPhrase() { BeginPhrase(Build<irs::ByPhrase>()); }

  void BeginPhrase(irs::ByPhrase& f) {
    *f.mutable_field_id() = FieldId();
    *f.mutable_dict() = Dict();
    phrase = &f;
    has_gap = false;
  }

  irs::ByPhrase& EndPhrase() {
    SDB_ASSERT(phrase != nullptr);
    auto& f = *phrase;
    phrase = nullptr;
    f.options().CheckWidth();
    _built_is_blank = f.options().empty();
    return f;
  }

  void SetGap(size_t min, size_t max) {
    if (has_gap) {
      const auto join = [](size_t before, size_t after) -> size_t {
        if (irs::pos_limits::IsOpenGap(before) ||
            irs::pos_limits::IsOpenGap(after)) {
          return irs::pos_limits::kOpenGap;
        }
        const auto gap = std::max<size_t>(before + after, 1) - 1;
        if (gap > irs::pos_limits::max()) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("phrase gaps around a word without tokens "
                                  "add up to more than ",
                                  irs::pos_limits::max()));
        }
        return gap;
      };
      min = join(offs_min, min);
      max = join(offs_max, max);
    }
    offs_min = min;
    offs_max = max;
    has_gap = true;
  }

  void SetGap(const auto& gap) {
    if (!gap.fits) {
      const std::string_view text{gap.text};
      const auto dash = text.find('-');
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("invalid phrase gap: ", text),
        ERR_HINT("A gap N-M needs N <= M <= ", irs::pos_limits::max(),
                 ". To search for this text, escape the dash: ",
                 text.substr(0, dash), "\\", text.substr(dash)));
    }
    SetGap(gap.value.min, gap.value.max);
  }

  auto Checked(const auto& number) {
    if (!number.fits) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
        ERR_MSG("number out of range: ", std::string_view{number.text}));
    }
    return number.value;
  }

  void SetSlop(irs::Filter* f, float value) {
    if (value > irs::ByPhraseOptions::kMaxSlop) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("slop too large (at most ",
                              irs::ByPhraseOptions::kMaxSlop, ")"));
    }
    const auto slop = static_cast<irs::PosAttr::value_t>(value);
    auto& options = *irs::utils::downCast<irs::ByPhrase>(*f).mutable_options();
    if (slop > 0 && options.HasIntervals()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("slop is incompatible with interval gaps (min-max)"),
        ERR_HINT("Use exact gaps (\"quick 2-2 fox\") with ~N, or drop the "
                 "slop."));
    }
    options.set_slop(slop);
  }

  // `(...)@k`: how many of the group's optional clauses a document needs.
  // Where the group requires nothing else, that is the group's own threshold.
  // Beside a required clause it is still a threshold -- Lucene's
  // `setMinimumNumberShouldMatch` says "if this method is used, then the
  // specified number of clauses is required" -- so the optional side moves to
  // a node of its own that the group then requires.
  void SetMinMatch(irs::Filter* f, int count) {
    auto& node = irs::utils::downCast<irs::BooleanFilter>(*f);
    const auto k = static_cast<size_t>(count);
    // An excluded clause requires nothing, so it does not stop the group's
    // optional side from being the group -- exactly as in `EndClauseList`.
    if (node.Size(irs::Occur::Must) == 0) {
      SetThreshold(node, k);
      return;
    }
    auto nested = std::make_unique<irs::BooleanFilter>();
    nested->Bucket(irs::Occur::Should) =
      std::exchange(node.Bucket(irs::Occur::Should), {});
    SetThreshold(*nested, k);
    node.SetMinShouldMatch(0);
    node.Add(std::move(nested), irs::Occur::Must);
  }

  void AddPhraseTerm(std::string_view word) {
    const auto text = Unescape(word);
    AddPhraseTokens(Tokens(text));
  }

  void AddPhraseTokens(std::span<const duckdb::string_t> tokens) {
    if (tokens.empty()) {
      return;
    }
    const auto pos = value_tokens->pos();
    for (size_t i = 0; i < tokens.size();) {
      const auto term = tokens[i].AsBytesView();
      size_t end = i + 1;
      bool same = true;
      for (; end < tokens.size() && pos[end] == pos[i]; ++end) {
        same = same && tokens[end].AsBytesView() == term;
      }
      if (same) {
        Emplace<irs::ByTermOptions>().term = term;
      } else {
        auto& set = Emplace<irs::TermSetOptions>().terms;
        for (size_t k = i; k < end; ++k) {
          set.emplace(tokens[k].AsBytesView());
        }
      }
      if (end < tokens.size()) {
        SetGap(pos[end] - pos[i], pos[end] - pos[i]);
      }
      i = end;
    }
  }

  void AddPhrasePrefix(std::string_view word) {
    word.remove_suffix(1);
    Emplace<irs::ByPrefixOptions>().term = Normalize(word);
  }

  void AddPhraseWildcard(std::string_view word) {
    const auto wildcard = FindPattern(word);
    auto& part = Emplace<irs::ByWildcardOptions>();
    part.term =
      Pattern(Normalize(word.substr(0, wildcard)), word.substr(wildcard));
    part.bytes = Bytes();
  }

  static size_t FindPattern(std::string_view word) noexcept {
    for (size_t i = 0; i != word.size(); ++i) {
      if (word[i] == '\\') {
        ++i;
      } else if (word[i] == '*' || word[i] == '?') {
        return i;
      }
    }
    return word.size();
  }

  irs::ByEditDistanceOptions& AddPhraseFuzzy(std::string_view word,
                                             bool has_value, float similarity) {
    auto& part = Emplace<irs::ByEditDistanceOptions>();
    part.term = Normalize(word);
    part.max_distance =
      static_cast<uint8_t>(FuzzyDistance(part.term, has_value, similarity));
    part.max_terms = fuzzy_max_terms;
    part.with_transpositions = true;
    part.unit = Unit();
    return part;
  }

  void AddPhraseFuzzyPrefix(std::string_view word, bool has_value,
                            float similarity) {
    word.remove_suffix(1);
    AddPhraseFuzzy(word, has_value, similarity).starts_with = true;
  }

  void BeginNGram(float threshold) {
    auto& f = Build<irs::ByNGramSimilarity>();
    *f.mutable_field_id() = FieldId();
    *f.mutable_dict() = Dict();
    f.mutable_options()->threshold = threshold;
    ngram = &f;
  }

  void AddNGram(std::string_view word) {
    SDB_ASSERT(ngram != nullptr);
    const auto text = Unescape(word);
    const auto tokens = Tokens(text);
    auto& ngrams = ngram->mutable_options()->ngrams;
    for (const auto& token : tokens) {
      ngrams.emplace_back(token.AsBytesView());
    }
    if (tokens.empty() && !FieldTokenizer()) {
      ngrams.push_back(text);
    }
  }

  irs::ByNGramSimilarity& EndNGram() {
    SDB_ASSERT(ngram != nullptr);
    auto& f = *ngram;
    ngram = nullptr;
    _built_is_blank = f.options().ngrams.empty();
    return f;
  }

  irs::ByPrefix& AddPrefix(std::string_view value) {
    auto& f = Build<irs::ByPrefix>();
    *f.mutable_field_id() = FieldId();
    *f.mutable_dict() = Dict();
    SDB_ASSERT(!value.empty() && value.back() == '*');
    value.remove_suffix(1);
    f.mutable_options()->term = Normalize(value);
    return f;
  }

  irs::ByWildcard& AddWildcard(std::string_view value) {
    auto& f = Build<irs::ByWildcard>();
    *f.mutable_field_id() = FieldId();
    *f.mutable_dict() = Dict();
    const auto wildcard = FindPattern(value);
    *f.mutable_options() = irs::ByWildcardOptions{
      Pattern(Normalize(value.substr(0, wildcard)), value.substr(wildcard))};
    f.mutable_options()->bytes = Bytes();
    return f;
  }

  irs::ByRange& AddRange(std::string_view min_val, std::string_view max_val,
                         bool inc_min, bool inc_max) {
    auto& f = Build<irs::ByRange>();
    *f.mutable_field_id() = FieldId();
    *f.mutable_dict() = Dict();
    auto& range = f.mutable_options()->range;
    if (min_val == "*") {
      range.min_type = irs::BoundType::Unbounded;
    } else {
      range.min = Normalize(min_val);
      range.min_type =
        inc_min ? irs::BoundType::Inclusive : irs::BoundType::Exclusive;
    }
    if (max_val == "*") {
      range.max_type = irs::BoundType::Unbounded;
    } else {
      range.max = Normalize(max_val);
      range.max_type =
        inc_max ? irs::BoundType::Inclusive : irs::BoundType::Exclusive;
    }
    return f;
  }

  static irs::bstring Pattern(irs::bytes_view literal, std::string_view word) {
    irs::bstring out;
    out.reserve(literal.size() + word.size());
    for (const auto c : literal) {
      if (c == irs::WildcardMatch::kAnyStr ||
          c == irs::WildcardMatch::kAnyChr ||
          c == irs::WildcardMatch::kEscape) {
        out += static_cast<irs::byte_type>(irs::WildcardMatch::kEscape);
      }
      out += c;
    }
    for (size_t i = 0; i != word.size(); ++i) {
      const auto c = word[i];
      switch (c) {
        case '\\':
          if (i + 1 != word.size()) {
            const auto next = word[++i];
            if (next != '*' && next != '?') {
              out += static_cast<irs::byte_type>('\\');
            }
            out += static_cast<irs::byte_type>(next);
          }
          break;
        case '*':
          out += static_cast<irs::byte_type>(irs::WildcardMatch::kAnyStr);
          break;
        case '?':
          out += static_cast<irs::byte_type>(irs::WildcardMatch::kAnyChr);
          break;
        case irs::WildcardMatch::kAnyStr:
        case irs::WildcardMatch::kAnyChr:
          out += static_cast<irs::byte_type>(irs::WildcardMatch::kEscape);
          out += static_cast<irs::byte_type>(c);
          break;
        default:
          out += static_cast<irs::byte_type>(c);
      }
    }
    return out;
  }

  // The clause the grammar has just finished. It stays here until a modifier
  // and a connector have said which bucket it belongs in, and a rule that
  // reads a suffix -- a boost, a fuzziness, `@k` -- still reaches it.
  template<typename Filter>
  Filter& Build() {
    auto filter = std::make_unique<Filter>();
    auto& ref = *filter;
    _built = std::move(filter);
    _built_is_blank = false;
    return ref;
  }

  // How many of a node's `Should` bucket a document needs. A threshold larger
  // than the bucket can never be reached, which the model spells as an
  // unsatisfiable required clause rather than as a smaller threshold.
  static void SetThreshold(irs::BooleanFilter& node, size_t count) {
    const auto size = node.Size(irs::Occur::Should);
    if (count > size) {
      node.Add(std::make_unique<irs::Empty>(), irs::Occur::Must);
      count = size;
    }
    // A threshold of none demands nothing of the optional bucket, so what the
    // node matches is what its required side says -- and it has none. The
    // include side is supplied here, exclusions or not: an exclusion narrows
    // what is included, it does not decide that nothing is.
    if (count == 0 && node.Size(irs::Occur::Must) == 0) {
      node.Bucket(irs::Occur::Should) = {};
      node.Add(std::make_unique<irs::All>(), irs::Occur::Must);
    }
    node.SetMinShouldMatch(static_cast<uint32_t>(count));
  }

  static irs::Occur BucketOf(Modifier mod, bool required) noexcept {
    switch (mod) {
      case Modifier::Required:
        return irs::Occur::Must;
      case Modifier::Not:
        return irs::Occur::MustNot;
      case Modifier::None:
        break;
    }
    return required ? irs::Occur::Must : irs::Occur::Should;
  }

  // `AND` binds both of the clauses it joins, so the one held back is
  // required if either the connector before it or the one after it was `AND`.
  void Place(bool next_is_and) {
    if (_list.pending) {
      current_root->Add(
        std::move(_list.pending),
        BucketOf(_list.pending_mod, _list.pending_and || next_is_and));
    }
  }

  struct ClauseList {
    irs::Filter::ptr pending;
    Modifier pending_mod{Modifier::None};
    bool pending_and = false;
    Field field;
  };

  struct OpenGroup {
    ClauseList outer;
    std::unique_ptr<irs::BooleanFilter> node;
  };

  ClauseList _list;
  const irs::analysis::Tokenizer* _tokens_for{nullptr};
  irs::Filter::ptr _built;
  bool _built_is_blank = false;
  std::vector<OpenGroup> _open;

  void AddTermTo(irs::BooleanFilter& node, irs::Occur occur,
                 std::string_view word) {
    const auto text = Unescape(word);
    const auto tokens = Tokens(text);
    if (tokens.size() < 2) {
      if (!tokens.empty() || !FieldTokenizer()) {
        AddTermTo(node, occur,
                  tokens.empty() ? irs::bytes_view{text}
                                 : tokens.front().AsBytesView());
      }
      return;
    }
    auto words = std::make_unique<irs::ByPhrase>();
    BeginPhrase(*words);
    AddPhraseTokens(tokens);
    EndPhrase();
    node.Add(std::move(words), occur);
  }

  void AddTermTo(irs::BooleanFilter& node, irs::Occur occur,
                 irs::bytes_view word) {
    node.Add(
      irs::TermClause{
        .field = FieldId(), .dict = Dict(), .term = irs::bstring{word}},
      occur);
  }

  void RequirePair(std::string_view name) {
    if (fn_terms.size() != 2) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("`", name,
                              "` is supported over two terms, where what it "
                              "bounds is a distance rather than a total"));
    }
  }

  irs::ByPhrase& FnPhrase(size_t offs_min, size_t offs_max) {
    BeginPhrase();
    bool first = true;
    for (const auto term : fn_terms) {
      if (!first) {
        SetGap(offs_min, offs_max);
      }
      first = false;
      AddPhraseTerm(term);
    }
    return EndPhrase();
  }

  static uint32_t Hex(char c) noexcept {
    if (c >= '0' && c <= '9') {
      return static_cast<uint32_t>(c - '0');
    }
    if (c >= 'a' && c <= 'f') {
      return static_cast<uint32_t>(c - 'a') + 10;
    }
    if (c >= 'A' && c <= 'F') {
      return static_cast<uint32_t>(c - 'A') + 10;
    }
    return 16;
  }

  static irs::bstring Unescape(std::string_view word) {
    irs::bstring out;
    out.reserve(word.size());
    for (size_t i = 0; i != word.size(); ++i) {
      if (word[i] != '\\' || i + 1 == word.size()) {
        out += static_cast<irs::byte_type>(word[i]);
        continue;
      }
      const auto next = word[++i];
      if (next != 'u' || i + 4 >= word.size()) {
        out += static_cast<irs::byte_type>(next);
        continue;
      }
      uint32_t code = 0;
      size_t digits = 0;
      for (; digits != 4; ++digits) {
        const auto digit = Hex(word[i + 1 + digits]);
        if (digit > 15) {
          break;
        }
        code = code * 16 + digit;
      }
      if (digits != 4) {
        out += static_cast<irs::byte_type>(next);
        continue;
      }
      i += 4;
      const re2::Rune rune = code;
      char utf8[re2::UTFmax];
      out.append(reinterpret_cast<const irs::byte_type*>(utf8),
                 re2::runetochar(utf8, &rune));
    }
    return out;
  }

  std::span<const duckdb::string_t> Tokens(const irs::bstring& text) {
    auto* analyzer = FieldTokenizer();
    if (!analyzer) {
      return {};
    }
    if (analyzer != _tokens_for) {
      value_tokens.emplace(analyzer->Traits());
      _tokens_for = analyzer;
    }
    value_analyzer.Analyze(
      *analyzer,
      duckdb::string_t{reinterpret_cast<const char*>(text.data()),
                       static_cast<uint32_t>(text.size())},
      *value_tokens);
    return value_tokens->terms();
  }

  irs::bstring Normalize(std::string_view word) {
    auto text = Unescape(word);
    const auto tokens = Tokens(text);
    return tokens.size() == 1 ? irs::bstring{tokens.front().AsBytesView()}
                              : text;
  }

  template<typename Part>
  Part& Emplace() {
    SDB_ASSERT(phrase != nullptr);
    auto* options = phrase->mutable_options();
    auto& part = has_gap ? options->push_back<Part>(offs_min, offs_max)
                         : options->push_back<Part>();
    has_gap = false;
    return part;
  }

  irs::Filter& ApplyFuzzy(irs::Filter* built, bool has_value, float value) {
    if (built->type() == irs::Type<irs::ByPhrase>::id()) {
      if (has_value) {
        SetSlop(built, value);
      }
      return *built;
    }
    if (built->type() == irs::Type<irs::ByPrefix>::id()) {
      auto& prefix = irs::utils::downCast<irs::ByPrefix>(*built);
      const auto boost = prefix.GetBoost();
      auto& f = FuzzyOf(prefix.options().term, has_value, value);
      f.mutable_options()->starts_with = true;
      f.SetBoost(boost);
      return f;
    }
    if (built->type() != irs::Type<irs::ByTerm>::id()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("a fuzziness applies to a term or a phrase, not to this"));
    }
    auto& term = irs::utils::downCast<irs::ByTerm>(*built);
    const auto boost = term.GetBoost();
    auto& f = FuzzyOf(term.options().term, has_value, value);
    f.SetBoost(boost);
    return f;
  }

  irs::ByEditDistance& FuzzyOf(irs::bstring value, bool has_value,
                               float similarity) {
    const auto distance = FuzzyDistance(value, has_value, similarity);
    return AddFuzzyTerm(std::move(value), distance);
  }

  irs::ByEditDistance& AddFuzzyPrefix(std::string_view value, bool has_value,
                                      float similarity) {
    SDB_ASSERT(!value.empty() && value.back() == '*');
    value.remove_suffix(1);
    auto& f = FuzzyOf(Normalize(value), has_value, similarity);
    f.mutable_options()->starts_with = true;
    return f;
  }

  // Lucene's older spelling of an edit distance: a similarity between zero
  // and one, which it turns into edits by the length of the term.
  // `FuzzyQuery.floatToEdits`.
  int FuzzyDistance(irs::bytes_view value, bool has_value,
                    float similarity) const {
    constexpr int kMaxEdits = 2;
    if (!has_value || similarity >= kMaxEdits) {
      return kMaxEdits;
    }
    if (similarity >= 1.F) {
      return static_cast<int>(similarity);
    }
    if (similarity <= 0.F) {
      return 0;
    }
    const auto length = static_cast<float>(
      irs::string_distance::CountUnits(Unit(), irs::ViewCast<char>(value)));
    return std::min(static_cast<int>((1.F - similarity) * length), kMaxEdits);
  }

  irs::ByEditDistance& AddFuzzyTerm(irs::bstring value, int distance) {
    auto& f = Build<irs::ByEditDistance>();
    *f.mutable_field_id() = FieldId();
    *f.mutable_dict() = Dict();
    f.mutable_options()->term = std::move(value);
    f.mutable_options()->max_distance = static_cast<uint8_t>(distance);
    f.mutable_options()->max_terms = fuzzy_max_terms;
    f.mutable_options()->with_transpositions = true;
    f.mutable_options()->unit = Unit();
    return f;
  }

  // Every document, which is what a query that names no term at all means.
  irs::All& AddAll() { return Build<irs::All>(); }

  irs::Filter& AddFieldExists() {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("field existence queries (`field:*`) are not supported"),
      ERR_HINT("A `*` on its own asks whether the field exists. A prefix is "
               "`term*`, a fuzzy prefix `term*~N`."));
  }

  void BeginFn() {
    fn_terms.clear();
    fn_other = {};
  }

  void AddFnTerm(std::string_view word) { fn_terms.emplace_back(word); }

  void AddFnOther(std::string_view kind) { fn_other = kind; }

  void RequireTerms(std::string_view name) const {
    if (!fn_other.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("`", name, "` over ", fn_other,
                              " is not supported: it would ask where the "
                              "matches lie, and only terms can be answered "
                              "for here"));
    }
  }

  irs::BooleanFilter& FnTerms(irs::Occur occur) {
    auto& f = Build<irs::BooleanFilter>();
    for (const auto word : fn_terms) {
      AddTermTo(f, occur, word);
    }
    _built_is_blank = f.Empty();
    return f;
  }

  irs::Filter& EndFnAny() {
    RequireTerms("fn:or");
    auto& f = FnTerms(irs::Occur::Should);
    SetThreshold(f, 1);
    return f;
  }

  irs::Filter& EndFnAll() {
    RequireTerms("fn:unordered");
    return FnTerms(irs::Occur::Must);
  }

  irs::Filter& EndFnAtLeast(int count) {
    RequireTerms("fn:atLeast");
    auto& f = FnTerms(irs::Occur::Should);
    SetThreshold(f, static_cast<size_t>(count));
    return f;
  }

  irs::Filter& EndFnOrdered() {
    RequireTerms("fn:ordered");
    return FnPhrase(1, irs::pos_limits::kOpenGap);
  }

  irs::Filter& EndFnMaxGaps(int gaps) {
    RequireTerms("fn:maxgaps");
    RequirePair("fn:maxgaps");
    return FnPhrase(1, static_cast<size_t>(gaps) + 1);
  }

  irs::Filter& EndFnMaxWidth(int width) {
    RequireTerms("fn:maxwidth");
    RequirePair("fn:maxwidth");
    if (width < 2) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("`fn:maxwidth` needs a width of at least two"));
    }
    return FnPhrase(1, static_cast<size_t>(width) - 1);
  }

  void Unsupported(std::string_view name) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("`", name, "` is not supported"));
  }

  irs::ByEditDistance& AddFuzzy(std::string_view value, bool has_value,
                                float similarity) {
    return FuzzyOf(Normalize(value), has_value, similarity);
  }

  irs::ByEditDistance& AddFnFuzzy(std::string_view value, int edits) {
    constexpr int kMaxEdits = 3;
    if (edits > kMaxEdits) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("`fn:fuzzyTerm` allows at most ", kMaxEdits,
                              " edits, got ", edits));
    }
    return AddFuzzyTerm(Normalize(value), edits);
  }
};

bool ParseQuery(ParserContext& ctx, std::string_view input);

}  // namespace irs
