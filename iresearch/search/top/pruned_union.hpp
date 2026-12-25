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

    uint32_t cost = 1;
    score_t max_score = 0;
    double prefix_score_sum = 0;
    double ratio = 0;
    uint64_t candidates = 0;
    uint64_t probes = 0;
    uint32_t coarse_rank = 0;
    bool coarse = false;
                   static void Observe(Entry& entry, uint32_t candidates,
                                       size_t probed) noexcept {
                     entry.candidates += candidates;
                     entry.probes += probed;
                     if (entry.candidates > kSurvivalWindow) {
                       entry.candidates /= 2;
                       entry.probes /= 2;
    }
  }

  static constexpr uint32_t kDrainLanes = 16;

  ABSL_CACHELINE_ALIGNED uint64_t _mask[irs::detail::kWindowWords]{};
  ABSL_CACHELINE_ALIGNED score_t _scores[irs::detail::kWindowDocs]{};
  ABSL_CACHELINE_ALIGNED doc_id_t
    _cand_docs[irs::detail::kWindowDocs + kDrainLanes];
  ABSL_CACHELINE_ALIGNED score_t
    _cand_scores[irs::detail::kWindowDocs + kDrainLanes];

  irs::containers::Fixed<Entry*> _sorted;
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

  static constexpr uint64_t kSurvivalWindow = 16 * doc_limits::kBlockSize;

