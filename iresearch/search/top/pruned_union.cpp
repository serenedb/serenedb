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

static constexpr double kDrainCost = 1.5;
static constexpr double kAdmitCost = 0.3;
static constexpr double kProbeCost = 6;
static constexpr double kDecodeCost = 0.2;
static constexpr double kCallCost = 15;
static constexpr double kDenseSecond = 2;
static constexpr double kDenseWindowPostings = 96;
static constexpr double kDenseSinglePostings = 400;
static constexpr double kSingleSurvival = 0.75;
static constexpr double kPromoteGain = 0.75;
static constexpr uint32_t kSingleSampleEvery = 4;
static constexpr uint64_t kMinCandidates = doc_limits::kBlockSize;
static constexpr uint32_t kDrainBits = 4;
static bool DenseDrain(size_t count, uint64_t live) noexcept {
  return count > kDrainBits * std::popcount(live);
}
bool Split(score_t score_threshold) {
  absl::c_sort(_sorted, [](const Entry* lhs, const Entry* rhs) noexcept {
    return lhs->ratio < rhs->ratio;
  });

  const auto threshold = static_cast<double>(score_threshold);
  const auto size = _sorted.size();
  double max_score_sum = 0;
  _first_essential = 0;
  _next_threshold = std::numeric_limits<score_t>::max();

  for (size_t i = 0; i != size; ++i) {
    const double sum = max_score_sum + _sorted[i]->max_score;
    if (sum < threshold) {
      max_score_sum = sum;
      if (i != _first_essential) {
        std::swap(_sorted[i], _sorted[_first_essential]);
      }
      _sorted[_first_essential]->prefix_score_sum = max_score_sum;
      ++_first_essential;
    } else {
      _next_threshold = std::min(_next_threshold, static_cast<score_t>(sum));
    }
  }

  if (_first_essential == size) {
    return false;
  }
  Finish(threshold);
  return true;
}

void Finish(double threshold) noexcept {
  _num_essential = _sorted.size() - _first_essential;
  _has_non_essential = _first_essential != 0;

  _first_required = _first_essential;
  if (_num_essential == 1) {
    double required = _sorted[_first_essential]->max_score;
    while (_first_required != 0) {
      double without = required;
      if (_first_required > 1) {
        without += _sorted[_first_required - 2]->prefix_score_sum;
      }
      if (without >= threshold) {
        break;
      }
      --_first_required;
      required += _sorted[_first_required]->max_score;
    }
  }
}

static double Survival(const Entry& entry) noexcept {
  if (entry.candidates < kMinCandidates) {
    return 0.0;
  }
  return static_cast<double>(entry.probes) /
         static_cast<double>(entry.candidates);
}

bool WindowPath(size_t first) const noexcept {
  if (_sorted.size() - first < 2) {
    return false;
  }
  uint32_t largest = 0;
  uint32_t second = 0;
  for (size_t i = first; i != _sorted.size(); ++i) {
    const auto cost = _sorted[i]->cost;
    if (cost > largest) {
      second = largest;
      largest = cost;
    } else if (cost > second) {
      second = cost;
    }
  }
  return second * (irs::detail::kWindowDocs / 2.0) >=
         kDenseSecond * _docs_count;
}

bool DensePromotion(size_t first, bool single) const noexcept {
  if constexpr (kExcludes) {
    return false;
  }
  const double postings = _postings * irs::detail::kWindowDocs / _docs_count;
  if (!single) {
    return postings >= kDenseWindowPostings;
  }
  return postings >= kDenseSinglePostings &&
         _promote_ticks % kSingleSampleEvery != 0 &&
         Survival(*_sorted[first - 1]) >= kSingleSurvival;
}

double Cost(double fill, size_t first, double scale, double windows,
            bool single) const noexcept {
  if (first == 0) {
    return fill * (1 + kAdmitCost);
  }
  double cost = fill * (1 + (single ? kAdmitCost : kDrainCost));
  for (size_t i = 0; i != first; ++i) {
    const auto& entry = *_sorted[i];
    const double probes = fill * Survival(entry);
    const double docs = entry.cost * scale;
    cost += probes * kProbeCost + windows * kCallCost +
            std::min(docs, probes * doc_limits::kBlockSize) * kDecodeCost;
  }
  return cost;
}

bool Promote(doc_id_t span) noexcept {
  const size_t scored = _first_essential;
  const bool single = _sorted.size() - scored == 1;
  if (!WindowPath(scored) && !DensePromotion(scored, single)) {
    return false;
  }
  const double scale = static_cast<double>(span) / _docs_count;
  const double windows = static_cast<double>(span) / irs::detail::kWindowDocs;
  double fill = 0;
  for (size_t i = scored; i != _sorted.size(); ++i) {
    fill += _sorted[i]->cost * scale;
  }
  double best = Cost(fill, scored, scale, windows, single) * kPromoteGain;
  for (size_t first = scored; first != 0;) {
    --first;
    if (_sorted[first]->max_score == 0) {
      break;
    }
    fill += _sorted[first]->cost * scale;
    const double cost = Cost(fill, first, scale, windows, false);
    if (cost < best) {
      best = cost;
      _first_essential = first;
    }
  }
  return _first_essential != scored;
}

bool Saturating() const noexcept {
  uint64_t postings = 0;
  for (size_t i = _first_essential; i != _sorted.size(); ++i) {
    postings += _sorted[i]->cost;
  }
  return postings >= static_cast<uint32_t>(_docs_end);
}

bool Refines(score_t threshold) const noexcept {
  double exact = 0;
  for (size_t i = 0; i != _first_essential; ++i) {
    exact += _sorted[i]->coarse ? 0 : _sorted[i]->max_score;
  }
  const auto& next = *_sorted[_first_essential];
  return exact + (next.coarse ? 0 : next.max_score) <
         static_cast<double>(threshold);
}

size_t DrainCandidates(doc_id_t min) {
  constexpr auto kBits = irs::detail::kWindowBits;
  auto live = LiveWordMask(_mask, irs::detail::kWindowWords);
#ifdef __AVX2__
  if (_dense_drain) {
    const auto count = DrainCompress(min, live);
    _dense_drain = DenseDrain(count, live);
    return count;
  }
#endif
  size_t count = 0;
  ForEachSetBit(live, [&](uint32_t i) IRS_FORCE_INLINE {
    auto word = std::exchange(_mask[i], 0);
    const uint32_t base = i * kBits;
    auto* const scores = _scores + base;
    auto* const docs_out = _cand_docs + count;
    auto* const scores_out = _cand_scores + count;
    const uint32_t bits = std::popcount(word);
    for (uint32_t j = 0; j != kDrainBits; ++j) {
      const auto bit = std::min<uint32_t>(std::countr_zero(word), kBits - 1);
      docs_out[j] = min + base + bit;
      scores_out[j] = scores[bit];
      word &= word - 1;
    }
    for (uint32_t j = kDrainBits; word != 0; ++j) {
      const uint32_t bit = std::countr_zero(word);
      docs_out[j] = min + base + bit;
      scores_out[j] = scores[bit];
      word &= word - 1;
    }
    std::fill_n(scores, kBits, 0.f);
    count += bits;
  });
#ifdef __AVX2__
  _dense_drain = DenseDrain(count, live) && HasAvx512();
#endif
  return count;
}

IRS_TARGET_AVX512 size_t DrainCompress(doc_id_t min, uint64_t live) {
  constexpr auto kBits = irs::detail::kWindowBits;
  const __m512i lanes =
    _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
  size_t count = 0;
  for (; live != 0; live = PopBit(live)) {
    const uint32_t i = std::countr_zero(live);
    const auto word = std::exchange(_mask[i], 0);
    const auto base = i * kBits;
    for (uint32_t q = 0; q != kBits / kDrainLanes; ++q) {
      const auto keep = static_cast<__mmask16>(word >> (q * kDrainLanes));
      auto* const scores = _scores + base + q * kDrainLanes;
      _mm512_storeu_si512(
        _cand_docs + count,
        _mm512_maskz_compress_epi32(
          keep, _mm512_add_epi32(
                  lanes, _mm512_set1_epi32(min + base + q * kDrainLanes))));
      _mm512_storeu_ps(_cand_scores + count,
                       _mm512_maskz_compress_ps(keep, _mm512_load_ps(scores)));
      _mm512_store_ps(scores, _mm512_setzero_ps());
      count += std::popcount(keep);
    }
  }
  return count;
}
