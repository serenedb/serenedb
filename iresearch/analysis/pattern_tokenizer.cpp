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

#include "pattern_tokenizer.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <re2/re2.h>
#include <re2/regexp.h>
#include <util/utf.h>

#include <algorithm>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/analysis/text/delim/split.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace irs::analysis {

class PatternRegexTokenizer;

}  // namespace irs::analysis
namespace irs {

template<>
struct Type<analysis::PatternRegexTokenizer>
  : Type<analysis::PatternTokenizer> {};

}  // namespace irs
namespace irs::analysis {

class PatternRegexTokenizer final
  : public TypedTokenizer<PatternRegexTokenizer> {
 public:
  PatternRegexTokenizer(std::unique_ptr<re2::RE2>&& pattern, int group)
    : TypedTokenizer{PatternTokenizer::kTraits},
      _pattern{std::move(pattern)},
      _group{group},
      _matches(static_cast<size_t>(std::max(group, 0)) + 1) {}

  template<TokenLayout Layout>
  bool DoFill(duckdb::string_t value, TokenSink& sink) {
    const char* const data_base = value.GetData();
    const size_t data_len = value.GetSize();
    if (data_len == 0) {
      return true;
    }
    const re2::StringPiece text(data_base, data_len);

    const auto emit = [&](size_t start, size_t end) {
      sink.EmitSlice<Layout>(
        data_base, data_base + data_len,
        Offs{static_cast<uint32_t>(start), static_cast<uint32_t>(end)});
    };

    size_t tok_begin = 0;
    size_t pos = 0;
    while (pos <= data_len &&
           _pattern->Match(text, pos, data_len, re2::RE2::UNANCHORED,
                           _matches.data(), _matches.size())) {
      const auto& match = _matches[0];
      const size_t match_start = static_cast<size_t>(match.data() - data_base);
      const size_t match_end = match_start + match.size();

      if (_group >= 0) {
        if (const auto& g = _matches[_group]; !g.empty()) {
          const size_t start = static_cast<size_t>(g.data() - data_base);
          emit(start, start + g.size());
        }
      } else if (match_start > tok_begin) {
        emit(tok_begin, match_start);
      }
      tok_begin = match_end;
      if (!match.empty()) {
        pos = match_end;
        continue;
      }
      pos = match_start + (match_start < data_len
                             ? utf8_utils::LengthFromChar8<1>(
                                 static_cast<byte_type>(data_base[match_start]))
                             : 1);
    }
    if (_group < 0 && tok_begin < data_len) {
      emit(tok_begin, data_len);
    }
    return true;
  }

 private:
  std::unique_ptr<re2::RE2> _pattern;
  int _group;
  std::vector<re2::StringPiece> _matches;
};

namespace {

re2::RE2::Options RegexOptions(int group) {
  re2::RE2::Options options;
  options.set_log_errors(false);
  options.set_never_capture(group <= 0);
  options.set_thread_safe(false);
  return options;
}

bool AppendLiteral(std::span<const re2::Rune> runes, bool fold_case,
                   bstring& literal) {
  for (const auto rune : runes) {
    if (fold_case && (rune >= 128 ||
                      absl::ascii_isalpha(static_cast<unsigned char>(rune)))) {
      return false;
    }
    char buf[re2::UTFmax];
    literal.append(reinterpret_cast<const byte_type*>(buf),
                   re2::runetochar(buf, &rune));
  }
  return true;
}

bool AppendLiteralOf(re2::Regexp& re, bool fold_case, bstring& literal) {
  const bool fold =
    fold_case || (re.parse_flags() & re2::Regexp::FoldCase) != 0;
  if (re.op() == re2::kRegexpLiteral) {
    const re2::Rune rune = re.rune();
    return AppendLiteral({&rune, 1}, fold, literal);
  }
  if (re.op() == re2::kRegexpLiteralString) {
    return AppendLiteral({re.runes(), static_cast<size_t>(re.nrunes())}, fold,
                         literal);
  }
  return false;
}

delim::PatternFinder SplitOnLiteral(std::span<const re2::Rune> runes,
                                    bool fold_case) {
  bstring literal;
  literal.reserve(runes.size() * utf8_utils::kMaxCharSize);
  if (!AppendLiteral(runes, fold_case, literal)) {
    return {};
  }
  return delim::FinderFor<delim::PatternFinder>(std::move(literal));
}

delim::PatternFinder SplitOnAlternation(re2::Regexp& re, bool fold_case) {
  std::vector<bstring> delimiters;
  delimiters.reserve(static_cast<size_t>(re.nsub()));
  for (int i = 0; i < re.nsub(); ++i) {
    bstring literal;
    if (!AppendLiteralOf(*re.sub()[i], fold_case, literal) || literal.empty()) {
      return {};
    }
    delimiters.push_back(std::move(literal));
  }
  return delim::FinderFor<delim::PatternFinder>(std::move(delimiters));
}

inline constexpr int kMaxClassRunes = 8;

delim::PatternFinder SplitOnRunes(re2::CharClass& cc) {
  if (cc.size() > kMaxClassRunes) {
    return {};
  }
  std::vector<bstring> delimiters;
  delimiters.reserve(static_cast<size_t>(cc.size()));
  for (const auto& range : cc) {
    if (range.lo <= 0xDFFF && range.hi >= 0xD800) {
      return {};
    }
    for (auto r = range.lo; r <= range.hi; ++r) {
      char buf[re2::UTFmax];
      delimiters.emplace_back(reinterpret_cast<const byte_type*>(buf),
                              re2::runetochar(buf, &r));
    }
  }
  if (delimiters.empty()) {
    return {};
  }
  return delim::FinderFor<delim::PatternFinder>(std::move(delimiters));
}

delim::PatternFinder DetectSplit(const re2::RE2& pattern, int group) {
  if (group > 0) {
    return {};
  }
  auto* re = pattern.Regexp();
  bool plus = false;
  bool greedy = true;
  for (; re->op() == re2::kRegexpPlus; re = re->sub()[0]) {
    plus = true;
    greedy = greedy && (re->parse_flags() & re2::Regexp::NonGreedy) == 0;
  }
  const bool fold_case = (re->parse_flags() & re2::Regexp::FoldCase) != 0;
  if (group < 0 && re->op() == re2::kRegexpLiteral) {
    const re2::Rune rune = re->rune();
    return SplitOnLiteral({&rune, 1}, fold_case);
  }
  if (group < 0 && re->op() == re2::kRegexpLiteralString) {
    return SplitOnLiteral({re->runes(), static_cast<size_t>(re->nrunes())},
                          fold_case);
  }
  if (group < 0 && re->op() == re2::kRegexpAlternate) {
    return SplitOnAlternation(*re, fold_case);
  }
  if (re->op() != re2::kRegexpCharClass || (group == 0 && !(plus && greedy))) {
    return {};
  }
  auto* cc = re->cc();
  if (cc->empty()) {
    return {};
  }
  const auto last = *(cc->end() - 1);
  if (last.hi >= 128 && (last.lo > 128 || last.hi != re2::Runemax)) {
    return group < 0 ? SplitOnRunes(*cc) : delim::PatternFinder{};
  }
  ByteSet set;
  for (const auto& range : *cc) {
    for (auto r = range.lo; r <= std::min(range.hi, re2::Rune{0xFF}); ++r) {
      set.Add(static_cast<byte_type>(r));
    }
  }
  if (group == 0) {
    for (auto& word : set.words) {
      word = ~word;
    }
  }
  return delim::FinderFor(set);
}

bool MatchesAnyByte(re2::Regexp& re) {
  if (re.op() == re2::kRegexpAnyByte) {
    return true;
  }
  return absl::c_any_of(std::span{re.sub(), static_cast<size_t>(re.nsub())},
                        [](re2::Regexp* sub) { return MatchesAnyByte(*sub); });
}

}  // namespace

duckdb::LogicalTypeId PatternTokenizer::ResolveTermType(
  const Options& options, const duckdb::LogicalType& input) {
  const auto type = TextOrBytes(type_name(), input);
  if (!absl::StrContains(options.pattern, "\\C")) {
    return type;
  }
  re2::RegexpStatus status;
  auto* regexp = re2::Regexp::Parse(options.pattern,
                                    static_cast<re2::Regexp::ParseFlags>(
                                      RegexOptions(options.group).ParseFlags()),
                                    &status);
  if (!regexp) {
    return type;
  }
  absl::Cleanup release = [regexp] { regexp->Decref(); };
  return MatchesAnyByte(*regexp) ? duckdb::LogicalTypeId::BLOB : type;
}

delim::PatternFinder PatternTokenizer::Detect(std::string_view pattern,
                                              int group) {
  const re2::RE2 regex{pattern, RegexOptions(group)};
  if (!regex.ok()) {
    return {};
  }
  return DetectSplit(regex, group);
}

Tokenizer::ptr PatternTokenizer::Make(const Options& opts,
                                      const MakeContext& /*ctx*/) {
  if (opts.pattern.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("split_by_pattern: empty pattern"));
  }
  auto regex =
    std::make_unique<re2::RE2>(opts.pattern, RegexOptions(opts.group));
  if (!regex->ok()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_REGULAR_EXPRESSION),
                    ERR_MSG("split_by_pattern: invalid regular expression: ",
                            regex->error()));
  }
  const int num_groups = regex->NumberOfCapturingGroups();
  if (opts.group < -1 || opts.group > num_groups) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("split_by_pattern: group ", opts.group,
              " out of range, pattern has ", num_groups, " capturing groups"));
  }
  if (auto split =
        delim::Make<PatternTokenizer>(DetectSplit(*regex, opts.group))) {
    return split;
  }
  return std::make_unique<PatternRegexTokenizer>(std::move(regex), opts.group);
}

}  // namespace irs::analysis
