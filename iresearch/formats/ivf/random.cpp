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

#include "iresearch/formats/ivf/random.hpp"

#include <cmath>
#include <utility>

namespace irs {

void RandomPermutation(std::span<int32_t> perm, int64_t seed) {
  const size_t n = perm.size();
  for (size_t i = 0; i < n; ++i) {
    perm[i] = static_cast<int32_t>(i);
  }
  VectorRandom rng{seed};
  for (size_t i = 0; i + 1 < n; ++i) {
    const auto j =
      i + static_cast<size_t>(rng.Int(static_cast<int32_t>(n - i)));
    std::swap(perm[i], perm[j]);
  }
}

void RandomNormal(std::span<float> out, int64_t seed) {
  const size_t n = out.size();
  const size_t blocks = n < 1024 ? 1 : 1024;
  VectorRandom rng0{seed};
  const int32_t a0 = rng0.Int();
  const int32_t b0 = rng0.Int();
  for (size_t block = 0; block < blocks; ++block) {
    VectorRandom rng{a0 + static_cast<int64_t>(block) * b0};
    double a = 0;
    double b = 0;
    double s = 0;
    bool second = false;
    const size_t end = (block + 1) * n / blocks;
    for (size_t i = block * n / blocks; i < end; ++i) {
      if (!second) {
        do {
          a = 2.0 * rng.Double() - 1;
          b = 2.0 * rng.Double() - 1;
          s = a * a + b * b;
        } while (s >= 1.0);
        out[i] = static_cast<float>(a * std::sqrt(-2.0 * std::log(s) / s));
      } else {
        out[i] = static_cast<float>(b * std::sqrt(-2.0 * std::log(s) / s));
      }
      second = !second;
    }
  }
}

void RandomSigns(std::span<float> out, int64_t seed) {
  absl::random_internal::pcg32_oneseq_engine rng{static_cast<uint64_t>(seed)};
  for (size_t i = 0; i < out.size();) {
    const uint32_t bits = rng();
    for (uint32_t b = 0; b < 32 && i < out.size(); ++b, ++i) {
      out[i] = ((bits >> b) & 1) != 0 ? -1.f : 1.f;
    }
  }
}

}  // namespace irs
