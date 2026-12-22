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

#include <absl/functional/function_ref.h>

#include <cstddef>
#include <cstdint>
#include <string_view>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/types/string_type.hpp"

namespace irs {

enum class TextUnit : uint8_t {
  Byte,
  Character,
};

enum class EditMetric : uint8_t {
  Levenshtein,
  DamerauLevenshtein,
  OptimalAlignment,
  Indel,
};

struct DistanceContext {
  absl::FunctionRef<void()> check_interrupt;
  duckdb::Allocator& allocator;
};

struct StringArgument {
  const duckdb::string_t* data;
  const uint32_t* sel;
  bool constant;

  const duckdb::string_t& operator[](size_t row) const noexcept {
    return data[sel ? sel[row] : row];
  }
};

struct DistanceBatch {
  TextUnit unit;
  StringArgument a;
  StringArgument b;
  const uint32_t* rows;
  size_t count;
  const DistanceContext& context;
};

uint64_t EditDistance(EditMetric metric, TextUnit unit, std::string_view a,
                      std::string_view b);

void EditDistances(EditMetric metric, const DistanceBatch& batch,
                   const uint64_t* limits, int64_t* out);

struct EditCosts {
  int64_t insertion;
  int64_t deletion;
  int64_t substitution;

  bool operator==(const EditCosts&) const = default;
};

void WeightedEditDistances(const EditCosts& costs, const DistanceBatch& batch,
                           int64_t* out);

enum class JaroMetric : uint8_t {
  Jaro,
  JaroWinkler,
};

double JaroSimilarity(JaroMetric metric, TextUnit unit, std::string_view a,
                      std::string_view b);

void JaroSimilarities(JaroMetric metric, const DistanceBatch& batch,
                      const double* cutoffs, double* out);

inline constexpr int64_t kDifferentLengths = -1;

void HammingDistances(const DistanceBatch& batch, int64_t* out);

void JaccardSimilarities(const DistanceBatch& batch, double* out);

}  // namespace irs
