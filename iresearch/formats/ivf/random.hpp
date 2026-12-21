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

#include <absl/random/internal/pcg_engine.h>

#include <cstdint>
#include <span>

namespace irs {

class VectorRandom {
 public:
  explicit VectorRandom(int64_t seed) : _rng{static_cast<uint64_t>(seed)} {}

  int32_t Int() { return static_cast<int32_t>(_rng() & 0x7fffffff); }

  int32_t Int(int32_t max) {
    return static_cast<int32_t>(_rng() % static_cast<uint32_t>(max));
  }

  float Float() {
    return static_cast<float>(_rng()) /
           static_cast<float>(decltype(_rng)::max());
  }

  double Double() {
    return static_cast<double>(_rng()) /
           static_cast<double>(decltype(_rng)::max());
  }

 private:
  absl::random_internal::pcg32_oneseq_engine _rng;
};

void RandomPermutation(std::span<int32_t> perm, int64_t seed);

void RandomNormal(std::span<float> out, int64_t seed);

void RandomSigns(std::span<float> out, int64_t seed);

}  // namespace irs
