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

#include "iresearch/core_functions/aggregate/algebraic/pair_moments.hpp"

#include <cstring>

#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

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

template<typename ADD>
IRS_FORCE_INLINE inline void ForEachBlock(const double* y, const double* x,
                                          idx_t rows, ADD&& add) {
  const auto whole = rows / LANES * LANES;
  for (idx_t row = 0; row < whole; row += LANES) {
    add(irs::simd::Load<Lanes>(y + row), irs::simd::Load<Lanes>(x + row),
        Lanes{} + 1.0);
  }
  if (whole < rows) {
    Lanes tail_y{};
    Lanes tail_x{};
    Lanes weights{};
    std::memcpy(&tail_y, y + whole, (rows - whole) * sizeof(double));
    std::memcpy(&tail_x, x + whole, (rows - whole) * sizeof(double));
    for (idx_t lane = 0; lane < rows - whole; lane++) {
      weights[lane] = 1.0;
    }
    add(tail_y, tail_x, weights);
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
  ForEachBlock(y, x, rows,
               [&](const Lanes& block_y, const Lanes& block_x,
                   const Lanes& weights) IRS_FORCE_INLINE {
                 sum_y += block_y;
                 sum_x += block_x;
                 offset_y += (block_y - first_y) * weights;
                 offset_x += (block_x - first_x) * weights;
               });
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
  ForEachBlock(y, x, rows,
               [&, mean_y = moments.mean_y, mean_x = moments.mean_x](
                 const Lanes& block_y, const Lanes& block_x,
                 const Lanes& weights) IRS_FORCE_INLINE {
                 const Lanes dy = (block_y - mean_y) * weights;
                 const Lanes dx = (block_x - mean_x) * weights;
                 squares_y += dy * dy;
                 squares_x += dx * dx;
                 products += dy * dx;
               });
  moments.squares_y = Total(squares_y);
  moments.squares_x = Total(squares_x);
  moments.products = Total(products);
  return moments;
}

}  // namespace duckdb
