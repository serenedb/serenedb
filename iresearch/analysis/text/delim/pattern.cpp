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

#include "iresearch/analysis/text/delim/pattern.hpp"

#include <absl/strings/ascii.h>
#include <re2/regexp.h>
#include <util/utf.h>

#include <algorithm>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/byte_set.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace irs::analysis::delim {
namespace {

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

PatternFinder SplitOnLiteral(std::span<const re2::Rune> runes, bool fold_case) {
  bstring literal;
  literal.reserve(runes.size() * utf8_utils::kMaxCharSize);
  if (!AppendLiteral(runes, fold_case, literal)) {
    return {};
  }
  return FinderFor<PatternFinder>(std::move(literal));
}

PatternFinder SplitOnAlternation(re2::Regexp& re, bool fold_case) {
  std::vector<bstring> delimiters;
  delimiters.reserve(static_cast<size_t>(re.nsub()));
  for (int i = 0; i < re.nsub(); ++i) {
    bstring literal;
    if (!AppendLiteralOf(*re.sub()[i], fold_case, literal) || literal.empty()) {
      return {};
    }
    delimiters.push_back(std::move(literal));
  }
  return FinderFor<PatternFinder>(std::move(delimiters));
}

inline constexpr int kMaxClassRunes = 8;

PatternFinder SplitOnRunes(re2::CharClass& cc) {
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
  return FinderFor<PatternFinder>(std::move(delimiters));
}

}  // namespace

re2::RE2::Options RegexOptions(int group) {
  re2::RE2::Options options;
  options.set_log_errors(false);
  options.set_never_capture(group <= 0);
  options.set_thread_safe(false);
  return options;
}

PatternFinder FinderFor(const re2::RE2& pattern, int group) {
  SDB_ASSERT(pattern.ok());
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
    return group < 0 ? SplitOnRunes(*cc) : PatternFinder{};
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
  return FinderFor(set);
}

}  // namespace irs::analysis::delim
