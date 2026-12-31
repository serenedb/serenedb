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

#include "server/function/aggregate/algebraic/pair_moments.hpp"

#include <concepts>
#include <cstring>

#include "iresearch/utils/bits/read_within_page.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"

namespace duckdb {
namespace {

using Lanes = irs::simd::Vec<double, 8>;
constexpr idx_t LANES = irs::simd::kLanes<Lanes>;

double Total(const Lanes& lanes) {
  double total = 0;
  for (idx_t lane = 0; lane < LANES; lane++) {
    total += lanes[lane];
  }
  return total;
}

template<typename ADD, std::same_as<double>... VALUES>
IRS_FORCE_INLINE inline void ForEachBlock(idx_t rows, ADD&& add,
                                          const VALUES*... columns) {
  const auto whole = rows / LANES * LANES;
  for (idx_t row = 0; row < whole; row += LANES) {
    add(Lanes{} + 1.0, irs::simd::Load<Lanes>(columns + row)...);
  }
  if (const auto rest = rows - whole; rest != 0) {
    static constexpr std::array<double, 2 * LANES> ONES{1, 1, 1, 1, 1, 1, 1, 1};
    const auto weights = irs::simd::Load<Lanes>(ONES.data() + LANES - rest);
    const auto tail = [&](const double* column) IRS_FORCE_INLINE {
      if (const auto* readable = ReadableWithinPage(
            reinterpret_cast<const char*>(column + whole), sizeof(Lanes))) {
        return weights != 0.0 ? irs::simd::Load<Lanes>(readable) : Lanes{};
      }
      Lanes block{};
      std::memcpy(&block, column + whole, rest * sizeof(double));
      return block;
    };
    add(weights, tail(columns)...);
  }
}

}  // namespace

PairMoments PairMoments::MeansOf(const double* y, const double* x, idx_t rows) {
  D_ASSERT(rows > 0);
  PairMoments moments;
  moments.count = rows;
  const auto n = static_cast<double>(rows);

  const auto first_y = y[0];
  const auto first_x = x[0];
  Lanes sum_y{};
  Lanes sum_x{};
  Lanes offset_y{};
  Lanes offset_x{};
  ForEachBlock(
    rows,
    [&](const Lanes& weights, const Lanes& block_y, const Lanes& block_x)
      IRS_FORCE_INLINE {
        sum_y += block_y;
        sum_x += block_x;
        offset_y += (block_y - first_y) * weights;
        offset_x += (block_x - first_x) * weights;
      },
    y, x);
  moments.sum_y = Total(sum_y);
  moments.sum_x = Total(sum_x);
  moments.mean_y = first_y + Total(offset_y) / n;
  moments.mean_x = first_x + Total(offset_x) / n;
  return moments;
}

PairMoments PairMoments::Of(const double* y, const double* x, idx_t rows) {
  auto moments = MeansOf(y, x, rows);
  Lanes squares_y{};
  Lanes squares_x{};
  Lanes products{};
  ForEachBlock(
    rows,
    [&, mean_y = moments.mean_y, mean_x = moments.mean_x](
      const Lanes& weights, const Lanes& block_y, const Lanes& block_x)
      IRS_FORCE_INLINE {
        const Lanes dy = (block_y - mean_y) * weights;
        const Lanes dx = (block_x - mean_x) * weights;
        squares_y += dy * dy;
        squares_x += dx * dx;
        products += dy * dx;
      },
    y, x);
  moments.squares_y = Total(squares_y);
  moments.squares_x = Total(squares_x);
  moments.products = Total(products);
  return moments;
}

PairMoments PairMoments::OfMany(const double* x, idx_t rows) {
  Lanes offsets{};
  ForEachBlock(
    rows,
    [&, first = x[0]](const Lanes& weights, const Lanes& block)
      IRS_FORCE_INLINE { offsets += (block - first) * weights; },
    x);
  const double mean = x[0] + Total(offsets) / static_cast<double>(rows);
  Lanes squares{};
  ForEachBlock(
    rows,
    [&](const Lanes& weights, const Lanes& block) IRS_FORCE_INLINE {
      const Lanes offset = (block - mean) * weights;
      squares += offset * offset;
    },
    x);
  return {.count = rows, .mean_x = mean, .squares_x = Total(squares)};
}

}  // namespace duckdb
