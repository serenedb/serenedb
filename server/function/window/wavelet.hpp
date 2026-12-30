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

#include <algorithm>
#include <array>
#include <bit>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/wavelet_matrix.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/function/aggregate/executor.hpp"

namespace duckdb {

class WindowWavelet {
 public:
  static constexpr idx_t kMaxFrames = 3;
  static constexpr idx_t kBuildChunk = irs::RankBitVector::kLineBits * 256;
  using Range = irs::WaveletMatrix::Range;
  using Ranges = std::array<Range, kMaxFrames>;

  explicit WindowWavelet(const idx_t max_count)
    : steps(LevelStep(std::bit_width(max_count)) + 1) {}

  void FinishIncluded() {
    const auto size = included.Size();
    if (!size) {
      return;
    }
    included.Finish();
    if (included.Rank1(size) == size) {
      included = {};
    }
  }

  Range RangeOf(const FrameBounds& frame) const {
    if (included.Size()) {
      return {included.Rank1(frame.start), included.Rank1(frame.end)};
    }
    return {frame.start, frame.end};
  }

  idx_t FrameRanges(std::span<const FrameBounds> frames, Ranges& ranges) const {
    D_ASSERT(frames.size() <= kMaxFrames);
    idx_t count = 0;
    for (idx_t f = 0; f < frames.size(); ++f) {
      ranges[f] = RangeOf(frames[f]);
      count += ranges[f].end - ranges[f].begin;
    }
    return count;
  }

  void Allocate(const idx_t count, const idx_t max_value,
                const Allocator& allocator) {
    matrix = irs::WaveletMatrix(count, std::bit_width(max_value), allocator);
    chunk_zeros.resize(irs::math::DivCeil64(count, kBuildChunk));
  }

  template<typename L, typename F>
  void Build(ClientContext& client, L& values, F&& finish) {
    SDB_PARK_ONCE_ON_FAILURE("pause_window_tree_build");
    const auto levels = matrix.Levels();
    if (chunk_zeros.size() <= 1) {
      steps.Run(0, 1, [&](idx_t) {
        const auto count = matrix.Size();
        for (idx_t level = 0; level < levels; ++level) {
          client.InterruptCheck();
          const auto input = values.AtLevel(level);
          matrix.SetZeros(level, matrix.CountZeros(level, input, 0, count));
          matrix.Partition(level, input, values.AfterLevel(level), 0, count, 0);
        }
        finish();
      });
      return;
    }
    const auto run = [&](const idx_t step, auto&& build) {
      steps.Run(step, chunk_zeros.size(), [&](const idx_t chunk) {
        client.InterruptCheck();
        const auto begin = chunk * kBuildChunk;
        build(chunk, begin,
              std::min<idx_t>(begin + kBuildChunk, matrix.Size()));
      });
    };
    for (idx_t level = 0; level < levels; ++level) {
      const auto step = LevelStep(level);
      run(step, [&](const idx_t chunk, const idx_t begin, const idx_t end) {
        chunk_zeros[chunk] =
          matrix.CountZeros(level, values.AtLevel(level), begin, end);
      });
      steps.Run(step + 1, 1, [&](idx_t) {
        idx_t zeros = 0;
        for (auto& chunk : chunk_zeros) {
          zeros += std::exchange(chunk, zeros);
        }
        matrix.SetZeros(level, zeros);
      });
      run(step + 2, [&](const idx_t chunk, const idx_t begin, const idx_t end) {
        matrix.Partition(level, values.AtLevel(level), values.AfterLevel(level),
                         begin, end, chunk_zeros[chunk]);
      });
    }
    steps.Run(LevelStep(levels), 1, [&](idx_t) { finish(); });
  }

  irs::RankBitVector included;
  irs::WaveletMatrix matrix;

 private:
  static idx_t LevelStep(const idx_t level) { return 3 * level; }

  SharedSteps steps;
  irs::TrackedVector<idx_t> chunk_zeros;
};

}  // namespace duckdb
