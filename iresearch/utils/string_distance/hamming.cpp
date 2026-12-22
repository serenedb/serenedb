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

#include <bit>
#include <cstdint>

#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_distance.hpp"
#include "iresearch/utils/string_distance/lanes.hpp"
#include "iresearch/utils/string_distance/units.hpp"

namespace irs {
namespace string_distance {
namespace {

constexpr uint8_t kThreeByteLead = 0xE0;

struct Comparison {
  int64_t different = 0;
  bool wide = false;
};

template<typename Unit, bool kLower = false>
IRS_FORCE_INLINE Comparison Compare(const Unit* IRS_RESTRICT a,
                                    const Unit* IRS_RESTRICT b,
                                    size_t size) noexcept {
  using Lane = WordOf<sizeof(Unit)>;
  using Block = simd::Vec<Lane, kBlock / sizeof(Unit)>;
  constexpr size_t kRun = 128 / sizeof(Unit);
  const auto unit_of = [](Unit unit) IRS_FORCE_INLINE {
    return kLower && static_cast<Lane>(unit - 'A') <= 'Z' - 'A'
             ? static_cast<Unit>(unit | 0x20)
             : unit;
  };
  Comparison result;
  size_t at = 0;
  for (; at + kRun <= size; at += kRun) {
    Lane different = 0;
    Lane seen = 0;
    for (size_t i = 0; i < kRun; ++i) {
      different += unit_of(a[at + i]) != unit_of(b[at + i]);
      seen |= a[at + i] | b[at + i];
    }
    result.different += different;
    result.wide |= seen >= kNonAscii;
  }
  constexpr size_t kStep = simd::kLanes<Block>;
  simd::U8x16 seen{};
  const auto compare = [&](const simd::U8x16& x,
                           const simd::U8x16& y) IRS_FORCE_INLINE {
    seen |= x | y;
    return uint32_t{
      simd::MoveMask(std::bit_cast<Block>(kLower ? ToLower(x) : x) !=
                     std::bit_cast<Block>(kLower ? ToLower(y) : y))};
  };
  if (size < kStep) {
    const auto load = [&](const Unit* units) IRS_FORCE_INLINE {
      return LoadBlock(reinterpret_cast<const uint8_t*>(units),
                       size * sizeof(Unit), 0);
    };
    result.different = std::popcount(compare(load(a), load(b)));
  } else if (at != size) {
    const auto load = [&](const Unit* units, size_t from) IRS_FORCE_INLINE {
      return simd::Load<simd::U8x16>(units + from);
    };
    for (; at + kStep < size; at += kStep) {
      result.different += std::popcount(compare(load(a, at), load(b, at)));
    }
    const size_t last = size - kStep;
    result.different +=
      std::popcount(compare(load(a, last), load(b, last)) >> (at - last));
  }
  result.wide |= simd::AnyHighBit(seen);
  return result;
}

template<typename Unit>
class DecodedPairs {
 public:
  explicit DecodedPairs(duckdb::ClientContext* context) noexcept
    : _buffers{context} {}

  IRS_FORCE_INLINE bool Count(std::string_view a, bool constant,
                              std::string_view b, int64_t& different) {
    const auto first =
      _constant.units.empty() ? DecodeInto<Unit>(_buffers.a, a) : _constant;
    if (constant) {
      _constant = first;
    }
    const auto second = DecodeInto<Unit>(_buffers.b, b);
    if (first.units.size() != second.units.size()) {
      different = kDifferentLengths;
      return true;
    }
    if (!first.exact && !second.exact) {
      return false;
    }
    different =
      Compare(first.units.data(), second.units.data(), second.units.size())
        .different;
    return true;
  }

 private:
  UnitBuffers _buffers;
  DecodedText<Unit> _constant{};
};

template<TextUnit kUnit>
IRS_FORCE_INLINE void CompareRows(const DistanceBatch& batch, int64_t* out) {
  constexpr bool kLower = kUnit == TextUnit::ByteToLower;
  constexpr bool kBytes = kUnit != TextUnit::Character;
  const auto [unit, a, b, rows, count, context] = ConstantFirst(batch);
  DecodedPairs<char16_t> short_units{context};
  DecodedPairs<char32_t> long_units{context};
  InterruptBudget budget{context};
  for (size_t i = 0; i < count; ++i) {
    const size_t at = rows ? rows[i] : i;
    const auto& x = a[at];
    const auto& y = b[at];
    if (x.GetSize() == y.GetSize() && x.IsInlined()) {
      const auto x_bytes = std::bit_cast<simd::U8x16>(x);
      const auto y_bytes = std::bit_cast<simd::U8x16>(y);
      if (kBytes || !simd::AnyHighBit(x_bytes | y_bytes)) {
        out[at] =
          std::popcount(simd::MoveMask((kLower ? ToLower(x_bytes) : x_bytes) !=
                                       (kLower ? ToLower(y_bytes) : y_bytes)));
        continue;
      }
    } else {
      budget.Spend(x.GetSize() / kWordChunks);
      const uint8_t* x_data = AsBytes(x.AsView()).data();
      const uint8_t* y_data = AsBytes(y.AsView()).data();
      if (x.GetSize() != y.GetSize()) {
        if (kBytes) {
          out[at] = kDifferentLengths;
          continue;
        }
      } else if (kBytes || *x_data < kNonAscii) {
        const auto [different, wide] =
          Compare<uint8_t, kLower>(x_data, y_data, x.GetSize());
        if (kBytes || !wide) {
          out[at] = different;
          continue;
        }
      }
    }
    const bool long_characters =
      y.GetSize() > 32 * kBlock && AsBytes(y.AsView())[0] >= kThreeByteLead;
    if (long_characters ||
        !short_units.Count(x.AsView(), a.constant, y.AsView(), out[at])) {
      long_units.Count(x.AsView(), a.constant, y.AsView(), out[at]);
    }
  }
}

}  // namespace
}  // namespace string_distance

void HammingDistances(const DistanceBatch& batch, int64_t* out) {
  Resolve<string_distance::IsaAxis>(
    HasAvx512(), [&]<string_distance::Isa kIsa> {
      Resolve(batch.unit, [&]<TextUnit kUnit> {
        string_distance::Compiled<
          kIsa, string_distance::CompareRows<kUnit>>::Run(batch, out);
      });
    });
}

}  // namespace irs
