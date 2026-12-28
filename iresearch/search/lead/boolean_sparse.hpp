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

#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/search/bitset/exclude_block.hpp"
#include "iresearch/search/lead/concept.hpp"
#include "iresearch/search/probe/concept.hpp"
#include "iresearch/search/scorers/make_conjunction.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/score_policy.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::lead {

template<Type Lead, typename Probes, typename Optional, typename Excludes,
         typename Score = utils::Empty>
class BooleanSparse {
 public:
  static constexpr bool kProbes = !std::is_same_v<Probes, utils::Empty>;
  static constexpr bool kOptional = !std::is_same_v<Optional, utils::Empty>;
  static constexpr bool kExcludes = !std::is_same_v<Excludes, utils::Empty>;
  static constexpr bool kScored = std::is_same_v<Score, detail::Scored>;
  static constexpr bool kInherited = std::is_same_v<Score, detail::Inherited>;
  static constexpr bool kDecides =
    kOptional && probe::OptionalDecides<Optional>();
  static constexpr bool kTracksDoc = kOptional && !kDecides;
  static_assert(kProbes || kOptional || kExcludes);
  static_assert(kScored || kDecides || !kOptional);
  static_assert(!kInherited || (!kProbes && !kOptional));

  template<typename LeadArgs, typename ProbesArgs, typename OptionalArgs,
           typename ExcludesArgs>
  BooleanSparse(std::piecewise_construct_t, LeadArgs&& lead,
                ProbesArgs&& probes, OptionalArgs&& optional,
                ExcludesArgs&& excludes, Score score = {})
    : _lead{std::make_from_tuple<Lead>(std::forward<LeadArgs>(lead))},
      _probes{std::make_from_tuple<Probes>(std::forward<ProbesArgs>(probes))},
      _optional{
        std::make_from_tuple<Optional>(std::forward<OptionalArgs>(optional))},
      _excludes{
        std::make_from_tuple<Excludes>(std::forward<ExcludesArgs>(excludes))},
      _score{score} {}

  BooleanSparse(BooleanSparse&&) = delete;
  BooleanSparse& operator=(BooleanSparse&&) = delete;

  IRS_FORCE_INLINE doc_id_t Next(doc_id_t max = doc_limits::kEOF) {
    return Converge(_lead.Next(), max);
  }

  IRS_FORCE_INLINE doc_id_t Seek(doc_id_t target,
                                 doc_id_t max = doc_limits::kEOF) {
    return Converge(_lead.Seek(target), max);
  }

  uint64_t Count(doc_id_t min, doc_id_t max)
    requires(!kScored && !kInherited)
  {
    if constexpr (!kProbes && !kOptional && LeafType<Lead>) {
      return CountLeaves(
        _lead, min, max, [&](const doc_id_t* docs, uint32_t len) {
          return len - detail::CountExcluded(_excludes, docs, len);
        });
    } else if constexpr (kProbes && !kOptional && !kExcludes &&
                         LeafType<Lead> &&
                         requires(Probes& probes, const doc_id_t* docs) {
                           probes.CountMembers(docs, uint32_t{});
                         }) {
      return CountLeaves(_lead, min, max,
                         [&](const doc_id_t* docs, uint32_t len) {
                           return _probes.CountMembers(docs, len);
                         });
    } else {
      uint64_t total = 0;
      for (auto doc = _lead.Seek(min); doc < max;) {
        if (!Aligned(doc)) {
          continue;
        }
        total += static_cast<uint64_t>(detail::Kept(_excludes, doc));
        doc = _lead.Next();
      }
      return total;
    }
  }

  uint32_t GatherAll(doc_id_t min, doc_id_t max, doc_id_t* IRS_RESTRICT out)
    requires(!kScored && !kInherited)
  {
    auto doc = _lead.Seek(min);
    return Gather<false>(doc, max, out, 0);
  }

  template<bool Capped = true>
  IRS_FORCE_INLINE uint32_t Gather(doc_id_t& doc, doc_id_t max,
                                   doc_id_t* IRS_RESTRICT out, uint32_t cap)
    requires(!kScored && !kInherited)
  {
    uint32_t n = 0;
    while (doc < max && (!Capped || n != cap)) {
      if (!Aligned(doc)) {
        continue;
      }
      out[n] = doc;
      n += static_cast<uint32_t>(detail::Kept(_excludes, doc));
      doc = _lead.Next();
    }
    if constexpr (Capped) {
      if (doc < max) {
        doc = Converge(doc, max);
      }
    }
    return n;
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot)
    requires(kScored || kInherited)
  {
    _lead.FetchScoreArgs(slot);
    if constexpr (kProbes) {
      _probes.FetchScoreArgs(slot);
    }
    if constexpr (kDecides) {
      _optional.FetchScoreArgs(slot);
    } else if constexpr (kOptional) {
      _optional.FetchScoreArgs(slot, _doc);
    }
  }

  void DeferScoreArgs() noexcept
    requires(kTracksDoc &&
             requires(Optional& optional) { optional.DeferScoreArgs(); })
  {
    _optional.DeferScoreArgs();
  }

  void GatherScoreArgs()
    requires(kTracksDoc &&
             requires(Optional& optional) { optional.GatherScoreArgs(); })
  {
    _optional.GatherScoreArgs();
  }

  ScoreFunction PrepareScore()
    requires(kScored || kInherited)
  {
    if constexpr (kInherited) {
      return _lead.PrepareScore();
    } else if constexpr (kOptional && !kDecides) {
      return _optional.PrepareScore(_score.inner, Required(), _score.absorbed);
    } else {
      return Required();
    }
  }

  void CollectScorers(std::vector<ScoreFunction>& out)
    requires(kScored || kInherited)
  {
    detail::AppendScorer(out, PrepareScore());
  }

 private:
  ScoreFunction Required()
    requires kScored
  {
    if constexpr (kProbes || kDecides) {
      std::vector<ScoreFunction> scorers;
      detail::AppendScorer(scorers, _lead.PrepareScore());
      if constexpr (kProbes) {
        _probes.CollectScorers(scorers);
      }
      if constexpr (kDecides) {
        detail::AppendScorer(scorers, _optional.PrepareScore());
      }
      return detail::MakeConjunctionScore(
        _score.inner, std::move(scorers),
        kOptional && !kDecides ? score_t{0} : _score.absorbed);
    } else {
      return _lead.PrepareScore();
    }
  }

  IRS_FORCE_INLINE bool Aligned(doc_id_t& doc) {
    if constexpr (kProbes) {
      const auto probe = _probes.Probe(doc);
      if (probe != doc) {
        doc = _lead.Seek(probe);
        return false;
      }
    }
    if constexpr (kDecides) {
      const auto probe = _optional.Probe(doc);
      if (probe != doc) {
        doc = _lead.Seek(probe);
        return false;
      }
    }
    return !detail::SkipSpan(_excludes, _lead, doc);
  }

  IRS_FORCE_INLINE doc_id_t Converge(doc_id_t doc, doc_id_t max) {
    while (doc < max) {
      if (!Aligned(doc)) {
        continue;
      }
      if (!detail::Kept(_excludes, doc)) {
        doc = _lead.Next();
        continue;
      }
      if constexpr (kTracksDoc) {
        _doc = doc;
      }
      return doc;
    }
    return doc;
  }

  Lead _lead;
  [[no_unique_address]] Probes _probes;
  [[no_unique_address]] Optional _optional;
  [[no_unique_address]] Excludes _excludes;
  [[no_unique_address]] utils::Need<kTracksDoc, doc_id_t> _doc{};
  [[no_unique_address]] Score _score;
};

}  // namespace irs::lead
