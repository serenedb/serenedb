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

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_distance.hpp"
#include "iresearch/utils/string_distance/edit_kernels.hpp"
#include "iresearch/utils/string_distance/lanes.hpp"
#include "iresearch/utils/string_distance/scratch.hpp"
#include "iresearch/utils/string_distance/units.hpp"

namespace irs::string_distance {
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

constexpr size_t kLongBytes = 32 * kBlock;
constexpr size_t kPairWindow = 4 * kWindowBytes;
constexpr size_t kConstantUnits = 12 * kWindowBytes;

class CharacterPairs {
 public:
  IRS_FORCE_INLINE int64_t Count(std::string_view a, bool constant,
                                 std::string_view b) {
    if (!_ready) {
      _ready = constant;
      _wide = HasSupplementary(a) ||
              (a.size() > kLongBytes && AsBytes(a)[0] >= kThreeByteLead);
      if (constant && CountUnits(TextUnit::Character, a) <= kConstantUnits) {
        _constant_size =
          _wide ? Load<char32_t>(a, _a).size() : Load<char16_t>(a, _a).size();
      }
    }
    return _wide ? CountAs<char32_t>(a, b) : CountAs<char16_t>(a, b);
  }

 private:
  template<typename Unit, size_t kSize>
  static std::span<const Unit> Load(
    std::string_view text, std::array<char32_t, kSize>& memory) noexcept {
    return LoadUnits(TextUnit::Character, text,
                     reinterpret_cast<Unit*>(memory.data()), UnitCodes<Unit>{});
  }

  template<typename Unit, size_t kSize>
  IRS_FORCE_INLINE static void Refill(
    std::string_view& text, std::span<const Unit>& ready,
    std::array<char32_t, kSize>& memory) noexcept {
    if (ready.empty() && !text.empty()) {
      ready = Load<Unit>(text.size() <= kPairWindow
                           ? std::exchange(text, {})
                           : TakeWindow(TextUnit::Character, text, kPairWindow),
                         memory);
    }
  }

  template<typename Unit>
  IRS_FORCE_INLINE int64_t CountAs(std::string_view a, std::string_view b) {
    std::span<const Unit> x{reinterpret_cast<const Unit*>(_a.data()),
                            _constant_size};
    std::span<const Unit> y;
    if (_constant_size != 0) {
      a = {};
    }
    int64_t different = 0;
    do {
      Refill(a, x, _a);
      Refill(b, y, _b);
      const size_t size = std::min(x.size(), y.size());
      different += Compare(x.data(), y.data(), size).different;
      x = x.subspan(size);
      y = y.subspan(size);
    } while ((!x.empty() || !a.empty()) && (!y.empty() || !b.empty()));
    return x.empty() && a.empty() && y.empty() && b.empty() ? different
                                                            : kImpossible;
  }

  bool _ready = false;
  bool _wide = false;
  size_t _constant_size = 0;
  std::array<char32_t, kConstantUnits + kDecodeMargin> _a;
  std::array<char32_t, kPairWindow + kDecodeMargin> _b;
};

template<TextUnit kUnit, bool kScattered>
IRS_FORCE_INLINE void CompareRows(const DistanceBatch& batch, int64_t* out) {
  constexpr bool kLower = kUnit == TextUnit::ByteToLower;
  constexpr bool kBytes = kUnit != TextUnit::Character;
  const DistanceBatch ordered = ConstantFirst(batch);
  CharacterPairs characters;
  InterruptBudget budget{ordered.context};
  for (size_t i = 0; i < ordered.count; ++i) {
    if constexpr (kScattered) {
      ordered.PrefetchAhead(i);
    }
    const uint32_t at = ordered.RowAt(i);
    const auto& x = ordered.a[at];
    const auto& y = ordered.b[at];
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
          out[at] = kImpossible;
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
    if constexpr (!kBytes) {
      out[at] = characters.Count(x.AsView(), ordered.a.constant, y.AsView());
    }
  }
}

}  // namespace

int64_t HammingDistance(TextUnit unit, std::string_view a, std::string_view b) {
  const duckdb::string_t x{a};
  const duckdb::string_t y{b};
  int64_t distance;
  HammingDistances({.unit = unit,
                    .a = {.data = &x, .sel = nullptr, .constant = false},
                    .b = {.data = &y, .sel = nullptr, .constant = false},
                    .rows = nullptr,
                    .count = 1,
                    .context = nullptr},
                   &distance);
  return distance;
}

void HammingDistances(const DistanceBatch& batch, int64_t* out) {
  Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
    Resolve(batch.unit, [&]<TextUnit kUnit> {
      Resolve(batch.IsScattered(), [&]<bool kScattered> {
        Compiled<kIsa, CompareRows<kUnit, kScattered>>::Run(batch, out);
      });
    });
  });
}

}  // namespace irs::string_distance
