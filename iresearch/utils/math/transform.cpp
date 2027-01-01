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

#include "iresearch/utils/math/transform.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/base/optimization.h>
#include <absl/numeric/int128.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <memory>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::limbs {
namespace {

constexpr size_t kFewPrimes = 2;
constexpr size_t kPrimes = 3;
constexpr size_t kFewPrimesBytes = 5;
constexpr size_t kOrderBits = 24;
constexpr size_t kRingPoints = 8;
constexpr size_t kRootPoints = 2 * kRingPoints;
constexpr size_t kFewestPoints = 4 * kRingPoints;
constexpr size_t kFewPrimesPoints = size_t{1} << 20;
constexpr size_t kMostPoints = size_t{1} << 21;
constexpr size_t kCachedPoints = 2048;
constexpr double kShift = 0x1p52;
constexpr double kRound = 0x1.8p52;

constexpr std::array<uint64_t, kPrimes> kModuli{
  866'942'856'462'337, 866'942'722'244'609, 866'942'470'586'369};

static_assert(absl::c_all_of(kModuli, [](uint64_t modulus) {
  return modulus % (uint64_t{1} << kOrderBits) == 1 &&
         static_cast<double>(modulus) < 0.77 * 0x1p50;
}));

consteval uint64_t MultiplyModulo(uint64_t left, uint64_t right,
                                  uint64_t modulus) {
  return absl::Uint128Low64(absl::uint128{left} * right % modulus);
}

consteval uint64_t PowerModulo(uint64_t base, uint64_t exponent,
                               uint64_t modulus) {
  uint64_t power = 1;
  for (; exponent != 0; exponent /= 2) {
    if (exponent % 2 != 0) {
      power = MultiplyModulo(power, base, modulus);
    }
    base = MultiplyModulo(base, base, modulus);
  }
  return power;
}

consteval uint64_t InverseModulo(uint64_t value, uint64_t modulus) {
  return PowerModulo(value % modulus, modulus - 2, modulus);
}

struct Factor {
  double value;
  double quotient;

  Factor operator-() const { return {-value, -quotient}; }
};

consteval Factor FactorOf(uint64_t value, uint64_t modulus) {
  const auto balanced = static_cast<double>(
    static_cast<int64_t>(value > modulus / 2 ? value - modulus : value));
  return {balanced, balanced / static_cast<double>(modulus)};
}

struct Modulus {
  double value;
  double inverse;
};

struct Prime {
  Modulus modulus;
  std::array<Factor, kOrderBits - 1> roots;
  std::array<Factor, kOrderBits> halves;
  std::array<Factor, kPrimes> inverses;
};

consteval Prime PrimeAt(size_t index) {
  const auto modulus = kModuli[index];
  Prime prime{.modulus = {.value = static_cast<double>(modulus),
                          .inverse = 1 / static_cast<double>(modulus)}};
  uint64_t base = 2;
  while (PowerModulo(base, (modulus - 1) / 2, modulus) == 1) {
    ++base;
  }
  auto root = PowerModulo(base, (modulus - 1) >> kOrderBits, modulus);
  for (auto i = prime.roots.size(); i-- > 0;) {
    prime.roots[i] = FactorOf(root, modulus);
    root = MultiplyModulo(root, root, modulus);
  }
  for (size_t i = 0; i != prime.halves.size(); ++i) {
    prime.halves[i] =
      FactorOf(InverseModulo(uint64_t{1} << i, modulus), modulus);
  }
  for (size_t i = 0; i != index; ++i) {
    prime.inverses[i] = FactorOf(InverseModulo(kModuli[i], modulus), modulus);
  }
  return prime;
}

constexpr auto kPrimeTable =
  []<size_t... I>(std::index_sequence<I...>) consteval {
    return std::array{PrimeAt(I)...};
  }(std::make_index_sequence<kPrimes>{});

template<typename V>
IRS_FORCE_INLINE V Splat(double value) {
  return value - V{};
}

template<typename V>
IRS_FORCE_INLINE V MulAdd(V left, double right, V sum) {
  return __builtin_elementwise_fma(left, Splat<V>(right), sum);
}

template<typename V>
IRS_FORCE_INLINE V RoundedProduct(V value, double factor) {
  return MulAdd(value, factor, Splat<V>(kRound)) - kRound;
}

template<typename V>
IRS_FORCE_INLINE V Reduce(V value, Modulus modulus) {
  return MulAdd<V>(-RoundedProduct(value, modulus.inverse), modulus.value,
                   value);
}

template<typename V>
IRS_FORCE_INLINE V Times(V value, Factor factor, Modulus modulus) {
  const V high = value * factor.value;
  const V low = MulAdd<V>(value, factor.value, -high);
  return MulAdd<V>(-RoundedProduct(value, factor.quotient), modulus.value,
                   high) +
         low;
}

struct Field {
  Modulus modulus;
  const double* roots;
  const double* quotients;

  IRS_FORCE_INLINE Factor RootAt(size_t i) const {
    return {roots[i], quotients[i]};
  }

  IRS_FORCE_INLINE Factor InverseAt(size_t i) const {
    return i == 0 ? RootAt(0) : -RootAt(3 * std::bit_floor(i) - 1 - i);
  }
};

void FillRoots(const Prime& prime, size_t count, double* __restrict roots,
               double* __restrict quotients) {
  irs::WithAvx512([&] IRS_FORCE_INLINE {
    const auto modulus = prime.modulus;
    roots[0] = 1;
    size_t level = 0;
    for (size_t half = 1; half != count; half *= 2) {
      const auto root = prime.roots[level++];
#pragma clang loop vectorize(assume_safety)
      for (size_t i = 0; i != half; ++i) {
        roots[half + i] = Times(roots[i], root, modulus);
      }
    }
    for (size_t i = 0; i != count; ++i) {
      quotients[i] = roots[i] / modulus.value;
    }
  });
}

IRS_FORCE_INLINE void ForwardPass(double* data, size_t quarter, size_t block,
                                  const Field& field) {
  const auto modulus = field.modulus;
  const auto half = field.RootAt(block);
  const auto first = field.RootAt(2 * block);
  const auto second = field.RootAt(2 * block + 1);
#pragma clang loop vectorize(assume_safety)
  for (size_t i = 0; i != quarter; ++i) {
    const auto a = Reduce(data[i], modulus);
    const auto b = data[quarter + i];
    const auto c = Times(data[2 * quarter + i], half, modulus);
    const auto d = Times(data[3 * quarter + i], half, modulus);
    const auto low = Times(b + d, first, modulus);
    const auto high = Times(b - d, second, modulus);
    data[i] = a + c + low;
    data[quarter + i] = a + c - low;
    data[2 * quarter + i] = a - c + high;
    data[3 * quarter + i] = a - c - high;
  }
}

IRS_FORCE_INLINE void InversePass(double* data, size_t quarter, size_t block,
                                  const Field& field) {
  const auto modulus = field.modulus;
  const auto half = field.InverseAt(block);
  const auto first = field.InverseAt(2 * block);
  const auto second = field.InverseAt(2 * block + 1);
#pragma clang loop vectorize(assume_safety)
  for (size_t i = 0; i != quarter; ++i) {
    const auto a = data[i];
    const auto b = data[quarter + i];
    const auto c = data[2 * quarter + i];
    const auto d = data[3 * quarter + i];
    const auto even = a + b;
    const auto odd = c + d;
    const auto low = Times(a - b, first, modulus);
    const auto high = Times(c - d, second, modulus);
    data[i] = Reduce(even + odd, modulus);
    data[quarter + i] = low + high;
    data[2 * quarter + i] = Times(even - odd, half, modulus);
    data[3 * quarter + i] = Times(low - high, half, modulus);
  }
}

void HalfPass(double* data, size_t half) {
  irs::WithAvx512([&] IRS_FORCE_INLINE {
#pragma clang loop vectorize(assume_safety)
    for (size_t i = 0; i != half; ++i) {
      const auto low = data[i];
      const auto high = data[half + i];
      data[i] = low + high;
      data[half + i] = low - high;
    }
  });
}

using Ring = simd::Vec<double, kRingPoints>;

struct WideRing {
  Ring high;
  Ring low;
};

IRS_FORCE_INLINE WideRing MultiplyRing(const Ring& left, const Ring& right,
                                       const Ring& wrapped) {
  constexpr double kHigh = 0x1.8p102;
  WideRing product{Splat<Ring>(kHigh), Ring{}};
  const auto add = [&]<size_t By, size_t... I>(
                     std::integral_constant<size_t, By>,
                     std::index_sequence<I...>) IRS_FORCE_INLINE {
    const Ring by =
      __builtin_shufflevector(wrapped, right, (kRingPoints - By + I)...);
    const Ring high = MulAdd<Ring>(by, left[By], product.high);
    product.low += MulAdd<Ring>(by, left[By], product.high - high);
    product.high = high;
  };
  [&]<size_t... By>(std::index_sequence<By...>) IRS_FORCE_INLINE {
    (add(std::integral_constant<size_t, By>{},
         std::make_index_sequence<kRingPoints>{}),
     ...);
  }(std::make_index_sequence<kRingPoints>{});
  product.high -= kHigh;
  return product;
}

IRS_FORCE_INLINE void MultiplyRings(double* __restrict left,
                                    double* __restrict right, size_t rings,
                                    size_t block, const Field& field) {
  constexpr size_t kAtOnce = 16;
  const auto modulus = field.modulus;
  std::array<Ring, kAtOnce> wrapped;
  std::array<WideRing, kAtOnce> products;
  for (const auto end = block + rings; block != end;) {
    const auto count = std::min(kAtOnce, end - block);
    for (size_t i = 0; i != count; ++i) {
      auto* const at = left + kRingPoints * i;
      auto* const by = right + kRingPoints * i;
      const auto root = field.RootAt((block + i) / 2);
      const Ring reduced = Reduce(simd::Load<Ring>(by), modulus);
      wrapped[i] = Times(reduced, (block + i) % 2 == 0 ? root : -root, modulus);
      simd::Store(by, reduced);
      simd::Store(at, Reduce(simd::Load<Ring>(at), modulus));
    }
    for (size_t i = 0; i != count; ++i) {
      products[i] =
        MultiplyRing(simd::Load<Ring>(left + kRingPoints * i),
                     simd::Load<Ring>(right + kRingPoints * i), wrapped[i]);
    }
    for (size_t i = 0; i != count; ++i) {
      const auto [high, low] = products[i];
      const Ring quotient = RoundedProduct<Ring>(high + low, modulus.inverse);
      simd::Store(left + kRingPoints * i,
                  MulAdd<Ring>(-quotient, modulus.value, high) + low);
    }
    left += kRingPoints * count;
    right += kRingPoints * count;
    block += count;
  }
}

void ConvolveBlock(double* left, double* right, size_t points, size_t block,
                   const Field& field) {
  if (points > kCachedPoints) {
    const auto quarter = points / 4;
    irs::WithAvx512([&] IRS_FORCE_INLINE {
      ForwardPass(left, quarter, block, field);
      ForwardPass(right, quarter, block, field);
    });
    for (size_t i = 0; i != 4; ++i) {
      ConvolveBlock(left + i * quarter, right + i * quarter, quarter,
                    4 * block + i, field);
    }
    irs::WithAvx512(
      [&] IRS_FORCE_INLINE { InversePass(left, quarter, block, field); });
    return;
  }
  irs::WithAvx512([&] IRS_FORCE_INLINE {
    size_t count = 1;
    for (auto quarter = points / 4; quarter >= kRingPoints; quarter /= 4) {
      for (size_t i = 0; i != count; ++i) {
        const auto at = 4 * quarter * i;
        ForwardPass(left + at, quarter, count * block + i, field);
        ForwardPass(right + at, quarter, count * block + i, field);
      }
      count *= 4;
    }
    MultiplyRings(left, right, count, count * block, field);
    for (auto quarter = kRingPoints; count != 1; quarter *= 4) {
      count /= 4;
      for (size_t i = 0; i != count; ++i) {
        InversePass(left + 4 * quarter * i, quarter, count * block + i, field);
      }
    }
  });
}

void Convolve(double* left, double* right, size_t points, const Field& field) {
  if (std::countr_zero(points / kRingPoints) % 2 == 0) {
    ConvolveBlock(left, right, points, 0, field);
    return;
  }
  const auto half = points / 2;
  HalfPass(left, half);
  HalfPass(right, half);
  ConvolveBlock(left, right, half, 0, field);
  ConvolveBlock(left + half, right + half, half, 1, field);
  HalfPass(left, half);
}

IRS_FORCE_INLINE double ToDouble(uint64_t bits) {
  return std::bit_cast<double>(bits | std::bit_cast<uint64_t>(kShift)) - kShift;
}

template<size_t Bytes>
IRS_FORCE_INLINE void PiecesToResidues(const char* __restrict bytes,
                                       size_t count, Modulus modulus,
                                       double* __restrict out) {
  constexpr size_t kHalfBits = 32;
  for (size_t i = 0; i != count; ++i) {
    const auto piece = absl::little_endian::Load64(bytes + Bytes * i);
    if constexpr (Bytes == sizeof(uint64_t)) {
      out[i] = Reduce(ToDouble(piece >> kHalfBits) * 0x1p32, modulus) +
               ToDouble(static_cast<uint32_t>(piece));
    } else {
      out[i] = ToDouble(piece & ((uint64_t{1} << (8 * Bytes)) - 1));
    }
  }
}

template<size_t Bytes>
void ToResidues(std::span<const uint64_t> number, Modulus modulus, double* out,
                size_t points) {
  constexpr size_t kRead = sizeof(uint64_t);
  const auto* const bytes = reinterpret_cast<const char*>(number.data());
  const auto size = number.size_bytes();
  const auto count = math::DivCeil64(size, Bytes);
  const auto whole = (size - kRead) / Bytes;
  std::array<char, 4 * kRead> rest{};
  std::memcpy(rest.data(), bytes + Bytes * whole, size - Bytes * whole);
  irs::WithAvx512([&] IRS_FORCE_INLINE {
    PiecesToResidues<Bytes>(bytes, whole, modulus, out);
    PiecesToResidues<Bytes>(rest.data(), count - whole, modulus, out + whole);
  });
  std::fill(out + count, out + points, 0.0);
}

constexpr size_t kJoinedPoints = 128;

template<size_t Primes>
using MixedDigits = std::array<std::array<uint64_t, kJoinedPoints>, Primes>;

template<size_t Primes>
IRS_FORCE_INLINE void ToMixedDigits(const double* __restrict residues,
                                    size_t points, size_t level, size_t count,
                                    MixedDigits<Primes>& __restrict digits) {
  for (size_t i = 0; i != count; ++i) {
    std::array<double, Primes> values;
#pragma clang loop unroll(full)
    for (size_t k = 0; k != Primes; ++k) {
      const auto& prime = kPrimeTable[k];
      auto value =
        Times(residues[points * k + i], prime.halves[level], prime.modulus);
#pragma clang loop unroll(full)
      for (size_t j = 0; j != Primes - 1; ++j) {
        if (j < k) {
          value = Times(value - values[j], prime.inverses[j], prime.modulus);
        }
      }
      values[k] = value + (value < 0 ? prime.modulus.value : 0);
      digits[k][i] = std::bit_cast<uint64_t>(values[k] + kShift) ^
                     std::bit_cast<uint64_t>(kShift);
    }
  }
}

template<size_t Primes>
IRS_FORCE_INLINE std::array<uint64_t, Primes> ValueOf(
  const MixedDigits<Primes>& digits, size_t i) {
  std::array<uint64_t, Primes> value{digits[Primes - 1][i]};
#pragma clang loop unroll(full)
  for (size_t k = 1; k != Primes; ++k) {
    auto carry = digits[Primes - 1 - k][i];
#pragma clang loop unroll(full)
    for (size_t j = 0; j != Primes; ++j) {
      if (j < k) {
        const auto product =
          absl::uint128{value[j]} * kModuli[Primes - 1 - k] + carry;
        value[j] = absl::Uint128Low64(product);
        carry = absl::Uint128High64(product);
      }
    }
    value[k] = carry;
  }
  return value;
}

template<size_t Primes, size_t Bytes>
void FromResidues(const double* residues, size_t points,
                  std::span<uint64_t> out) {
  constexpr size_t kWords = Bytes / sizeof(uint64_t);
  constexpr size_t kBits = 8 * (Bytes % sizeof(uint64_t));
  const auto level =
    static_cast<size_t>(std::countr_zero(points / kRingPoints));
  auto* to = reinterpret_cast<char*>(out.data());
  auto left = out.size_bytes();
  std::array<uint64_t, Primes> carry{};
  ABSL_CACHELINE_ALIGNED MixedDigits<Primes> digits;
  std::array<char, kJoinedPoints * Bytes + sizeof(uint64_t)> bytes;
  while (left != 0) {
    irs::WithAvx512([&] IRS_FORCE_INLINE {
      ToMixedDigits<Primes>(residues, points, level,
                            std::min(kJoinedPoints, points), digits);
    });
    residues += kJoinedPoints;
    const auto done = std::min(left, kJoinedPoints * Bytes);
    const auto count = math::DivCeil64(done, Bytes);
    for (size_t i = 0; i != count; ++i) {
      const auto value = ValueOf<Primes>(digits, i);
      unsigned long long up = 0;
#pragma clang loop unroll(full)
      for (size_t j = 0; j != Primes; ++j) {
        carry[j] = __builtin_addcll(carry[j], value[j], up, &up);
      }
      absl::little_endian::Store64(bytes.data() + Bytes * i, carry[0]);
#pragma clang loop unroll(full)
      for (size_t j = 0; j != Primes; ++j) {
        const auto low = j + kWords < Primes ? carry[j + kWords] : 0;
        const auto high = j + kWords + 1 < Primes ? carry[j + kWords + 1] : 0;
        carry[j] = absl::Uint128Low64(absl::MakeUint128(high, low) >> kBits);
      }
    }
    std::memcpy(to, bytes.data(), done);
    to += done;
    left -= done;
  }
}

}  // namespace

Transform::Transform(size_t limbs)
  : _points{std::max(std::bit_ceil(limbs), kFewestPoints)},
    _primes{limbs * sizeof(uint64_t) <= _points * kFewPrimesBytes &&
                _points <= kFewPrimesPoints
              ? kFewPrimes
              : kPrimes} {
  SDB_ASSERT(_points <= kMostPoints);
}

size_t Transform::Room() const {
  return Work() + _points + 2 * _points / kRootPoints +
         ABSL_CACHELINE_SIZE / sizeof(double);
}

void Transform::Multiply(uint64_t* out, std::span<const uint64_t> left,
                         std::span<const uint64_t> right,
                         std::span<uint64_t> room,
                         InterruptBudget& budget) const {
  SDB_ASSERT(room.size() >= Room());
  void* at = room.data();
  auto space = room.size_bytes();
  auto* const residues =
    static_cast<double*>(std::align(ABSL_CACHELINE_SIZE, 1, at, space));
  auto* const others = residues + Work();
  auto* const roots = others + _points;
  const auto root_count = _points / kRootPoints;
  irs::Resolve(_primes == kFewPrimes, [&]<bool IsFew> {
    constexpr size_t kBytes = IsFew ? kFewPrimesBytes : sizeof(uint64_t);
    for (size_t i = 0; i != _primes; ++i) {
      budget.Spend(kRootPoints * _points);
      const auto& prime = kPrimeTable[i];
      auto* const values = residues + i * _points;
      FillRoots(prime, root_count, roots, roots + root_count);
      ToResidues<kBytes>(left, prime.modulus, values, _points);
      ToResidues<kBytes>(right, prime.modulus, others, _points);
      Convolve(values, others, _points,
               {.modulus = prime.modulus,
                .roots = roots,
                .quotients = roots + root_count});
    }
    FromResidues<IsFew ? kFewPrimes : kPrimes, kBytes>(
      residues, _points, {out, left.size() + right.size()});
  });
}

}  // namespace irs::limbs
