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

#include <absl/algorithm/container.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/string/scattered_texts.hpp"
#include "iresearch/utils/string/text_unit.hpp"

namespace irs {

inline constexpr int64_t kNotAllowed = int64_t{1} << 61;

struct EditCosts {
  int64_t insertion = kNotAllowed;
  int64_t deletion = kNotAllowed;
  int64_t substitution = kNotAllowed;
  int64_t swap = kNotAllowed;

  bool operator==(const EditCosts&) const = default;
};

inline constexpr EditCosts kLevenshtein{
  .insertion = 1, .deletion = 1, .substitution = 1};
inline constexpr EditCosts kDamerauLevenshtein{
  .insertion = 1, .deletion = 1, .substitution = 1, .swap = 1};
inline constexpr EditCosts kLcs{.insertion = 1, .deletion = 1};
inline constexpr EditCosts kHamming{.substitution = 1};

struct StringArgument {
  const duckdb::string_t* data;
  const uint32_t* sel;
  bool constant;

  const duckdb::string_t& operator[](size_t row) const noexcept {
    return data[sel ? sel[row] : row];
  }

  template<bool kFlat>
  IRS_FORCE_INLINE const duckdb::string_t& At(size_t row) const noexcept {
    return kFlat ? data[row] : (*this)[row];
  }
};

enum class RowLayout : uint8_t {
  Flat,
  Selected,
  Scattered,
};

struct DistanceBatch {
  TextUnit unit;
  StringArgument a;
  StringArgument b;
  const uint32_t* rows;
  size_t count;
  duckdb::ClientContext* context;

  size_t RowAt(size_t i) const noexcept { return rows ? rows[i] : i; }

  RowLayout Layout(bool skips_a) const noexcept {
    if (IsScattered()) {
      return RowLayout::Scattered;
    }
    return !rows && !b.sel && (skips_a || !a.sel) ? RowLayout::Flat
                                                  : RowLayout::Selected;
  }

  bool IsScattered() const noexcept {
    return absl::c_any_of(std::array{&a, &b}, [&](const StringArgument* texts) {
      return AreTextsScattered(count,
                               [&](size_t i) { return &(*texts)[RowAt(i)]; });
    });
  }

  void PrefetchAhead(size_t i) const noexcept {
    for (const auto* texts : {&a, &b}) {
      if (!texts->constant) {
        PrefetchTextAhead(i, count, [&](size_t i) IRS_FORCE_INLINE {
          return &(*texts)[RowAt(i)];
        });
      }
    }
  }
};

inline constexpr int64_t kImpossible = -1;

enum class CheckKind : uint8_t {
  AsClose,
  Equal,
};

template<typename T>
struct DistanceCheck {
  const T* bounds = nullptr;
  CheckKind kind = CheckKind::AsClose;
  bool negated = false;
  bool* answers = nullptr;
};

int64_t EditDistance(const EditCosts& costs, TextUnit unit, std::string_view a,
                     std::string_view b,
                     uint64_t limit = std::numeric_limits<uint64_t>::max());

void EditDistances(const EditCosts& costs, const DistanceBatch& batch,
                   const uint64_t* limits, int64_t* out);

const EditCosts* NamedCosts(const EditCosts& costs) noexcept;

void CheckEditDistances(const EditCosts& costs, const DistanceBatch& batch,
                        const DistanceCheck<int64_t>& check);

int64_t LargestEditDistance(const EditCosts& costs, size_t a,
                            size_t b) noexcept;

int64_t AlignmentDistance(
  TextUnit unit, std::string_view a, std::string_view b,
  uint64_t limit = std::numeric_limits<uint64_t>::max());

void AlignmentDistances(const DistanceBatch& batch, const uint64_t* limits,
                        int64_t* out);

void CheckAlignmentDistances(const DistanceBatch& batch,
                             const DistanceCheck<int64_t>& check);

enum class JaroMetric : uint8_t {
  Jaro,
  JaroWinkler,
};

double JaroSimilarity(JaroMetric metric, TextUnit unit, std::string_view a,
                      std::string_view b, double cutoff = 0);

void JaroSimilarities(JaroMetric metric, const DistanceBatch& batch,
                      const double* cutoffs, double* out);

void CheckJaroSimilarities(JaroMetric metric, const DistanceBatch& batch,
                           const DistanceCheck<double>& check);

void JaccardSimilarities(const DistanceBatch& batch, double* out);

}  // namespace irs
