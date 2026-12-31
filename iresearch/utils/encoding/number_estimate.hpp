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

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/encoding/number_writer.hpp"

namespace irs::encoding {

struct Sample {
  std::vector<uint64_t> values;
  std::vector<uint32_t> ends;
  double share = 1;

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
