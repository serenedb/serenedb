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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/encoding/number_writer.hpp"

namespace irs::encoding {

struct ReadNanos {
  using OfShare = double (*)(double share) noexcept;

  static constexpr double kLine = 0.01;
  static constexpr double kPlace = 0.5;
  static constexpr double kDictionary = 0.15;
  static constexpr double kLists = 0.13;
  static constexpr double kTuples = 0.04;
  static constexpr double kCut = 0.04;
  static constexpr double kPowers = 0.06;
  static constexpr double kDivisor = 0.5;
  static constexpr double kPlain = 0.2;
  static constexpr double kTree = 0.15;
  static constexpr double kSum = 0.02;

  static constexpr double Packed(double outside) noexcept {
    return outside == 0 ? 0.03 : 0.07 + 0.5 * outside;
  }

  static constexpr double Delta(double outside) noexcept {
    return outside == 0 ? 0.055 : 0.11 + 0.95 * outside;
  }

  static constexpr double Runs(double runs) noexcept {
    return std::min(0.04 + 0.8 * runs, 0.13);
  }

  static constexpr double Stride(size_t rows) noexcept {
    return rows == 1 ? kSum : 0.15;
  }

  static constexpr double Usual(double others) noexcept {
    return std::min(0.05 + 1.3 * others, 0.115);
  }

  static constexpr double BitsOutside(OfShare nanos, double price,
                                      size_t outside, size_t rows) noexcept {
    const auto n = static_cast<double>(rows);
    return (nanos(static_cast<double>(outside) / n) - nanos(0)) * n / price;
  }
};

struct Sample {
  std::vector<uint64_t> values;
  std::vector<uint32_t> ends;
  double share = 1;
  double idle = 0;

  size_t Size() const noexcept { return values.size(); }

  double Changes() const noexcept;

  template<typename F>
  void ForEachPiece(F&& f) const {
    size_t from = 0;
    for (const uint32_t end : ends) {
      if (end != from) {
        f(std::span{values}.subspan(from, end - from));
      }
      from = end;
    }
  }
};

struct BinChoice {
  std::vector<uint64_t> lows;
  double bits = 0;
};

struct Option {
  NumberKind kind = NumberKind::Packed;
  double bits = 0;
  double nanos = 0;
  bool based = false;
  bool frequent = false;
  uint8_t log2 = 0;
  uint32_t stride = 0;
  uint64_t unit = 0;
  uint64_t base = 0;
  DecimalStep step;

  double Score(double price) const noexcept { return bits + nanos / price; }
};

struct Outlook {
  static constexpr double kUnknown = -1;

  size_t size = 0;
  double changes = kUnknown;
  unsigned type_bits = 64;
  bool floats = false;
  bool dense = false;
  std::optional<absl::FunctionRef<double()>> count_different;
};

double PlacesBits(double share) noexcept;

constexpr double BinPrice(size_t picks, size_t size) noexcept {
  return 1.5 + 48.0 * static_cast<double>(picks) / static_cast<double>(size);
}

BinChoice SplitBins(std::span<const uint64_t> sorted, size_t room, size_t cuts,
                    double price);

std::vector<Option> Estimate(const Sample& sample, const Outlook& outlook,
                             const NumberConfig& config, unsigned depth);

}  // namespace irs::encoding
