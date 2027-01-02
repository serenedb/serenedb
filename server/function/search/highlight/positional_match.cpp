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

#include "server/function/search/highlight/positional_match.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <span>
#include <utility>

#include "iresearch/search/match/compiled_phrase.hpp"
#include "iresearch/search/match/ngram_matcher.hpp"
#include "iresearch/search/match/phrase_of.hpp"

namespace sdb::connector::highlight {
namespace {

template<typename Matcher>
class PhraseMatch final : public PositionalMatch {
 public:
  template<typename... Args>
  explicit PhraseMatch(std::span<const irs::TermInterval> intervals,
                       Args&&... args)
    : PositionalMatch{intervals.size()},
      _matcher{intervals.size(), std::forward<Args>(args)...} {
    for (size_t i = 0; i != intervals.size(); ++i) {
      _matcher.Position(i) = {&_parts[i], intervals[i]};
    }
    _matcher.Finish();
  }

  void Append(size_t limit, std::vector<irs::offsets::Range>& hits) final {
    if (absl::c_any_of(_parts,
                       [](const auto& part) { return part.DocFreq() == 0; })) {
      return;
    }
    for (auto& part : _parts) {
      part.reset();
    }
    for (bool found = limit != 0 && _matcher.Match(); found;) {
      const auto [start, end] = _matcher.Offsets();
      hits.emplace_back(start, end);
      found = --limit != 0 && _matcher.NextAlignment();
    }
  }

 private:
  Matcher _matcher;
};

class NGramMatch final : public PositionalMatch {
 public:
  NGramMatch(size_t ngrams, size_t min_match)
    : PositionalMatch{ngrams},
      _is_found{ngrams},
      _matcher{ngrams, ngrams, min_match},
      _min_match{min_match} {
    for (size_t i = 0; i != ngrams; ++i) {
      _matcher.Slot(i) = {_is_found[i], _parts[i]};
    }
  }

  void Append(size_t limit, std::vector<irs::offsets::Range>& hits) final {
    size_t found = 0;
    for (size_t i = 0; i != _parts.size(); ++i) {
      _parts[i].reset();
      _is_found[i] = _parts[i].DocFreq() != 0;
      found += _is_found[i];
    }
    if (found < _min_match || !_matcher.Match(found, 1)) {
      return;
    }
    const auto matches = _matcher.Offsets();
    for (const auto& match : matches.first(std::min(limit, matches.size()))) {
      hits.emplace_back(match.start, match.end);
    }
  }

 private:
  irs::containers::Fixed<irs::doc_id_t> _is_found;
  irs::ngram::NGramMatcher<irs::ngram::NGramPosition> _matcher;
  size_t _min_match;
};

}  // namespace

PositionalMatch::ptr PositionalMatch::Make(const irs::ByPhraseOptions& phrase) {
  using irs::detail::PhraseMatch;
  const struct {
    irs::PosAttr::value_t slop;
    irs::PosAttr::value_t max_width;
    bool has_open;
    bool has_intervals;
  } shape{
    .slop = phrase.slop(),
    .max_width = phrase.max_width(),
    .has_open =
      absl::c_any_of(phrase,
                     [](const auto& part) {
                       return irs::pos_limits::IsOpenGap(part.offs_max);
                     }),
    .has_intervals = phrase.HasIntervals(),
  };
  const auto positions = irs::PositionsOf(phrase);
  return irs::Resolve<irs::detail::PhraseMatchAxis>(shape, [&]<PhraseMatch M> {
    return irs::detail::ResolveMatcher<M, TokenPositions,
                                       irs::detail::IsScaled(M), true>(
      shape, [&]<typename Matcher>(auto... args) -> ptr {
        return std::make_unique<highlight::PhraseMatch<Matcher>>(
          std::span<const irs::TermInterval>{positions}, args...);
      });
  });
}

PositionalMatch::ptr PositionalMatch::Make(
  const irs::ByNGramSimilarityOptions& ngrams) {
  const auto count = ngrams.ngrams.size();
  return std::make_unique<NGramMatch>(
    count, irs::MinMatchCount(count, ngrams.threshold));
}

}  // namespace sdb::connector::highlight
