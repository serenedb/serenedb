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

#include <cstdint>
#include <string_view>

#include "iresearch/utils/distance/string_distance.hpp"

namespace irs::string_distance {

enum class EditMetric : uint8_t {
  Levenshtein,
  DamerauLevenshtein,
  Alignment,
  Lcs,
};

int64_t KernelDistance(EditMetric metric, TextUnit unit, std::string_view a,
                       std::string_view b, uint64_t limit);

void KernelDistances(EditMetric metric, const DistanceBatch& batch,
                     const uint64_t* limits, int64_t* out);

void CheckDistances(EditMetric metric, const DistanceBatch& batch,
                    const DistanceCheck<int64_t>& check);

struct WeightedCosts {
  int64_t gap;
  int64_t substitution;
};

int64_t WeightedDistance(const WeightedCosts& costs, TextUnit unit,
                         std::string_view a, std::string_view b);

void WeightedDistances(const WeightedCosts& costs, const DistanceBatch& batch,
                       int64_t* out);

int64_t HammingDistance(TextUnit unit, std::string_view a, std::string_view b);

void HammingDistances(const DistanceBatch& batch, int64_t* out);

}  // namespace irs::string_distance
