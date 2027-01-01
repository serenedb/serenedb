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

#include <absl/base/optimization.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/boolean/clause_rank.hpp"
#include "iresearch/search/top/root.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::top {

class PrunedUnion : public Root {
 protected:
  struct Clause {
    uint32_t cost = 1;
    score_t max_score = 0;
    double prefix_score_sum = 0;
    double ratio = 0;
    uint64_t candidates = 0;
    uint64_t probes = 0;
    uint32_t coarse_rank = 0;
    bool coarse = false;
  };

  PrunedUnion(size_t size, doc_id_t docs);

  PrunedUnion(PrunedUnion&&) = delete;
  PrunedUnion& operator=(PrunedUnion&&) = delete;

  void RankRoots(std::span<irs::detail::LeafBound> roots);

  bool Split(score_t score_threshold);

  void Finish(double threshold) noexcept;

  bool Promote(doc_id_t span, bool excludes) noexcept;

  bool Saturating() const noexcept;

  bool Refines(score_t threshold) const noexcept;

  size_t DrainCandidates(doc_id_t min);

  IRS_FORCE_INLINE static void Observe(Clause& clause, uint32_t candidates,
                                       size_t probed) noexcept {
    clause.candidates += candidates;
    clause.probes += probed;
    if (clause.candidates > kSurvivalWindow) {
      clause.candidates /= 2;
      clause.probes /= 2;
    }
  }

  static constexpr uint32_t kDrainLanes = 16;

  ABSL_CACHELINE_ALIGNED uint64_t _mask[irs::detail::kWindowWords]{};
  ABSL_CACHELINE_ALIGNED score_t _scores[irs::detail::kWindowDocs]{};
  ABSL_CACHELINE_ALIGNED doc_id_t
    _cand_docs[irs::detail::kWindowDocs + kDrainLanes];
  ABSL_CACHELINE_ALIGNED score_t
    _cand_scores[irs::detail::kWindowDocs + kDrainLanes];

  irs::containers::Fixed<Clause*> _sorted;
  size_t _first_essential = 0;
  size_t _first_required = 0;
  size_t _num_essential = 0;
  bool _has_non_essential = false;
  bool _dense_drain = false;
  score_t _next_threshold = std::numeric_limits<score_t>::lowest();
  const double _docs_count;
  const doc_id_t _docs_end;
  uint32_t _promote_ticks = 0;
  double _postings = 0;
  std::vector<double> _coarse_sums;

 private:
  static constexpr uint64_t kSurvivalWindow = 16 * doc_limits::kBlockSize;

  static double Survival(const Clause& clause) noexcept;

  bool WindowPath(size_t first) const noexcept;

  bool DensePromotion(size_t first, bool single) const noexcept;

  double Cost(double fill, size_t first, double scale, double windows,
              bool single) const noexcept;

#ifdef __AVX2__
  IRS_TARGET_AVX512 size_t DrainCompress(doc_id_t min, uint64_t live);
#endif
};

}  // namespace irs::top
