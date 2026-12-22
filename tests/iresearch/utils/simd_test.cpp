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

#include <array>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <iresearch/utils/cpu_features.hpp>
#include <iresearch/utils/simd.hpp>
#include <limits>
#include <random>
#include <type_traits>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

using namespace irs;

template<typename V, typename Pick>
V Random(std::mt19937& gen, Pick&& pick) {
  V v;
  for (size_t i = 0; i != simd::kLanes<V>; ++i) {
    v[i] = static_cast<simd::Element<V>>(pick(gen));
  }
  return v;
}

template<typename V>
int64_t Sum(const V& v) {
  int64_t sum = 0;
  for (size_t i = 0; i != simd::kLanes<V>; ++i) {
    sum += v[i];
  }
  return sum;
}

template<size_t N>
void CheckMulAddPairs(std::mt19937& gen) {
  std::uniform_int_distribution<int> u7{0, 127};
  std::uniform_int_distribution<int> i8{-128, 127};
  const auto a = Random<simd::Vec<uint8_t, N>>(gen, u7);
  const auto b = Random<simd::Vec<int8_t, N>>(gen, i8);
  const auto pairs = simd::MulAddPairs<N>(a, b);
  for (size_t i = 0; i != N / 2; ++i) {
    ASSERT_EQ(a[2 * i] * b[2 * i] + a[2 * i + 1] * b[2 * i + 1], pairs[i]);
  }
}

template<size_t N>
void CheckAddPairs(std::mt19937& gen) {
  std::uniform_int_distribution<int> i16{-32768, 32767};
  const auto v = Random<simd::Vec<int16_t, N>>(gen, i16);
  const auto pairs = simd::AddPairs<N>(v);
  for (size_t i = 0; i != N / 2; ++i) {
    ASSERT_EQ(int32_t{v[2 * i]} + v[2 * i + 1], pairs[i]);
  }
}

template<size_t N>
void CheckDotI8(std::mt19937& gen) {
  std::uniform_int_distribution<int> i8{-127, 127};
  std::uniform_int_distribution<int> start{-1000, 1000};
  const auto acc = Random<simd::Vec<int32_t, N / 4>>(gen, start);
  const auto a = Random<simd::Vec<int8_t, N>>(gen, i8);
  const auto b = Random<simd::Vec<int8_t, N>>(gen, i8);
  int64_t want = Sum(acc);
  for (size_t i = 0; i != N; ++i) {
    want += a[i] * b[i];
  }
  ASSERT_EQ(want, Sum(simd::DotI8<N>(acc, a, b)));
}

template<size_t N>
void CheckDotI16(std::mt19937& gen) {
  std::uniform_int_distribution<int> i16{-32768, 32767};
  std::uniform_int_distribution<int> start{-1000, 1000};
  const auto acc = Random<simd::Vec<int32_t, N / 2>>(gen, start);
  const auto a = Random<simd::Vec<int16_t, N>>(gen, i16);
  const auto b = Random<simd::Vec<int16_t, N>>(gen, i16);
  int64_t want = Sum(acc);
  for (size_t i = 0; i != N; ++i) {
    want += int64_t{a[i]} * b[i];
  }
  ASSERT_EQ(want, Sum(simd::DotI16<N>(acc, a, b)));
}

template<typename V>
void CheckScanCarry(std::mt19937_64& gen) {
  using T = irs::simd::Element<V>;
  constexpr size_t kN = irs::simd::kLanes<V>;
  for (int rep = 0; rep != 1000; ++rep) {
    V values;
    for (size_t i = 0; i != kN; ++i) {
      values[i] = static_cast<T>(gen());
    }
    auto expected = static_cast<T>(gen());
    V carry = V{} + expected;
    V sums = values;
    irs::simd::ScanCarry(sums, carry);
    for (size_t i = 0; i != kN; ++i) {
      expected = static_cast<T>(expected + values[i]);
      ASSERT_EQ(expected, sums[i]) << "lane " << i;
    }
    for (size_t i = 0; i != kN; ++i) {
      ASSERT_EQ(expected, carry[i]) << "lane " << i;
    }
  }
}

}  // namespace

TEST(simd_test, scan_carry_continues_a_running_sum) {
  std::mt19937_64 gen{7};
  ASSERT_NO_FATAL_FAILURE(CheckScanCarry<irs::simd::U32x8>(gen));
  ASSERT_NO_FATAL_FAILURE(CheckScanCarry<irs::simd::U32x16>(gen));
  ASSERT_NO_FATAL_FAILURE(CheckScanCarry<irs::simd::U64x4>(gen));
  ASSERT_NO_FATAL_FAILURE((CheckScanCarry<irs::simd::Vec<uint16_t, 16>>(gen)));
  ASSERT_NO_FATAL_FAILURE((CheckScanCarry<irs::simd::U8x32>(gen)));
}

TEST(simd_test, scan_by_quarters_is_a_running_sum) {
  std::mt19937_64 gen{11};
  for (int rep = 0; rep != 1000; ++rep) {
    irs::simd::U32x16 values;
    for (size_t i = 0; i != irs::simd::kLanes<irs::simd::U32x16>; ++i) {
      values[i] = static_cast<uint32_t>(gen());
    }
    auto sums = values;
    irs::simd::InclusiveScanByQuarters(sums);
    uint32_t expected = 0;
    for (size_t i = 0; i != irs::simd::kLanes<irs::simd::U32x16>; ++i) {
      expected += values[i];
      ASSERT_EQ(expected, sums[i]) << "lane " << i;
    }
  }
}

namespace {

template<typename V>
V RandomLanes(std::mt19937_64& gen) {
  V lanes;
  for (size_t i = 0; i != irs::simd::kLanes<V>; ++i) {
    lanes[i] = static_cast<irs::simd::Element<V>>(gen());
  }
  return lanes;
}

template<typename V>
void CheckShiftEach(std::mt19937_64& gen) {
  using L = irs::simd::Element<V>;
  constexpr uint32_t kBits = 8 * sizeof(L);
  for (int rep = 0; rep != 200; ++rep) {
    const auto v = RandomLanes<V>(gen);
    V down;
    V up;
    for (size_t i = 0; i != irs::simd::kLanes<V>; ++i) {
      down[i] = static_cast<L>(1 + gen() % (kBits - 1));
      up[i] = static_cast<L>(gen() % kBits);
    }
    const auto lower = irs::simd::ShiftEachDown(v, down);
    const auto upper = irs::simd::ShiftEachUp(v, up);
    for (size_t i = 0; i != irs::simd::kLanes<V>; ++i) {
      ASSERT_EQ(static_cast<L>(v[i] >> down[i]), lower[i]);
      ASSERT_EQ(static_cast<L>(v[i] << up[i]), upper[i]);
    }
  }
}

template<typename V>
void CheckHalves(std::mt19937_64& gen) {
  using L = irs::simd::Element<V>;
  constexpr size_t kN = irs::simd::kLanes<V>;
  constexpr size_t kHalf = 16 / sizeof(L);
  const auto a = RandomLanes<V>(gen);
  const auto b = RandomLanes<V>(gen);
  const auto low = irs::simd::ZipInHalves<L, false>(a, b);
  const auto high = irs::simd::ZipInHalves<L, true>(a, b);
  for (size_t i = 0; i != kN; ++i) {
    const size_t from = i / kHalf * kHalf + i % kHalf / 2;
    ASSERT_EQ(i % 2 == 0 ? a[from] : b[from], low[i]);
    ASSERT_EQ(i % 2 == 0 ? a[from + kHalf / 2] : b[from + kHalf / 2], high[i]);
  }
  if constexpr (sizeof(L) > 1) {
    using Narrow = std::conditional_t<
      sizeof(L) == 2, uint8_t,
      std::conditional_t<sizeof(L) == 4, uint16_t, uint32_t>>;
    constexpr auto kMask = std::numeric_limits<Narrow>::max();
    const V small_a = a & kMask;
    const V small_b = b & kMask;
    const auto narrow = irs::simd::NarrowInHalves<Narrow>(small_a, small_b);
    for (size_t i = 0; i != 2 * kN; ++i) {
      const size_t at = i / (2 * kHalf) * kHalf + i % kHalf;
      ASSERT_EQ(static_cast<Narrow>(i / kHalf % 2 == 0 ? a[at] : b[at]),
                narrow[i]);
    }
  }
}

template<typename V, uint32_t kBits>
void CheckJoinFields(std::mt19937_64& gen) {
  using L = irs::simd::Element<V>;
  const V v = RandomLanes<V>(gen) & static_cast<L>((uint64_t{1} << kBits) - 1);
  const auto joined = irs::simd::JoinFields<kBits>(v);
  for (size_t i = 0; i != irs::simd::kLanes<V> / 2; ++i) {
    ASSERT_EQ(uint64_t{v[2 * i]} | (uint64_t{v[2 * i + 1]} << kBits), joined[i])
      << kBits << " bits";
  }
}

template<typename V>
void CheckJoinFieldsOfEveryWidth(std::mt19937_64& gen) {
  constexpr uint32_t kWidths = 8 * sizeof(irs::simd::Element<V>) - 1;
  [&]<uint32_t... W>(std::integer_sequence<uint32_t, W...>) {
    (CheckJoinFields<V, W + 1>(gen), ...);
  }(std::make_integer_sequence<uint32_t, kWidths>{});
}

}  // namespace

TEST(simd_test, shifts_every_lane_by_its_own_amount) {
  std::mt19937_64 gen{11};
  ASSERT_NO_FATAL_FAILURE((CheckShiftEach<irs::simd::Vec<uint16_t, 16>>(gen)));
  ASSERT_NO_FATAL_FAILURE(CheckShiftEach<irs::simd::U32x8>(gen));
  ASSERT_NO_FATAL_FAILURE(CheckShiftEach<irs::simd::U64x4>(gen));
}

TEST(simd_test, zips_and_narrows_within_every_16_bytes) {
  std::mt19937_64 gen{12};
  ASSERT_NO_FATAL_FAILURE(CheckHalves<irs::simd::U8x32>(gen));
  ASSERT_NO_FATAL_FAILURE((CheckHalves<irs::simd::Vec<uint16_t, 16>>(gen)));
  ASSERT_NO_FATAL_FAILURE(CheckHalves<irs::simd::U32x8>(gen));
  ASSERT_NO_FATAL_FAILURE(CheckHalves<irs::simd::U64x4>(gen));
}

TEST(simd_test, joins_neighbouring_fields_of_every_width) {
  std::mt19937_64 gen{13};
  ASSERT_NO_FATAL_FAILURE(CheckJoinFieldsOfEveryWidth<irs::simd::U8x32>(gen));
  ASSERT_NO_FATAL_FAILURE(
    (CheckJoinFieldsOfEveryWidth<irs::simd::Vec<uint16_t, 16>>(gen)));
  ASSERT_NO_FATAL_FAILURE(CheckJoinFieldsOfEveryWidth<irs::simd::U32x8>(gen));
}

TEST(simd_test, baseline_level_turns_off_every_runtime_extension) {
  setenv("IRS_SIMD_LEVEL", "baseline", 1);
  const auto features = irs::DetectCpuFeatures();
  unsetenv("IRS_SIMD_LEVEL");
  EXPECT_FALSE(features.avx512);
  EXPECT_FALSE(features.avx512_vbmi2);
  EXPECT_FALSE(features.avx512_vpopcntdq);
  EXPECT_FALSE(features.avx512_vnni);
  EXPECT_FALSE(features.dotprod);
  EXPECT_FALSE(features.i8mm);
  EXPECT_FALSE(features.sve);
  EXPECT_FALSE(features.sve2);
  EXPECT_EQ(features.sve_bytes, 0);
}

TEST(simd_test, mul_add_pairs_sums_adjacent_products) {
  std::mt19937 gen{1};
  for (int rep = 0; rep != 1000; ++rep) {
    CheckMulAddPairs<16>(gen);
    CheckMulAddPairs<32>(gen);
  }
  const auto a = simd::U8x32{} + uint8_t{127};
  const auto b = simd::I8x32{} + int8_t{-128};
  const auto pairs = simd::MulAddPairs<32>(a, b);
  for (size_t i = 0; i != 16; ++i) {
    ASSERT_EQ(-2 * 127 * 128, pairs[i]);
  }
}

TEST(simd_test, add_pairs_widens_adjacent_lanes) {
  std::mt19937 gen{2};
  for (int rep = 0; rep != 1000; ++rep) {
    CheckAddPairs<8>(gen);
    CheckAddPairs<16>(gen);
  }
}

TEST(simd_test, dot_i8_adds_every_product) {
  std::mt19937 gen{3};
  for (int rep = 0; rep != 1000; ++rep) {
    CheckDotI8<16>(gen);
    CheckDotI8<32>(gen);
  }
  const auto a = simd::I8x32{} + int8_t{-127};
  ASSERT_EQ(32 * 127 * 127, Sum(simd::DotI8<32>(simd::I32x8{}, a, a)));
  ASSERT_EQ(-32 * 127 * 127, Sum(simd::DotI8<32>(simd::I32x8{}, a, -a)));
}

TEST(simd_test, dot_i16_adds_every_product) {
  std::mt19937 gen{4};
  for (int rep = 0; rep != 1000; ++rep) {
    CheckDotI16<8>(gen);
    CheckDotI16<16>(gen);
  }
}

template<typename Dots>
void CheckDots(std::mt19937& gen) {
  std::uniform_int_distribution<int> i8{-127, 127};
  std::uniform_int_distribution<int> u4{0, 15};
  const auto a = Random<simd::I8x32>(gen, i8);
  const auto b = Random<simd::I8x32>(gen, i8);
  const auto u = Random<simd::U8x32>(gen, u4);
  int64_t dot = 0;
  int64_t mul_add = 0;
  for (size_t i = 0; i != 32; ++i) {
    dot += a[i] * b[i];
    mul_add += u[i] * b[i] + u[i] * a[i];
  }
  ASSERT_EQ(dot, Sum(Dots::template Dot<32>(simd::I32x8{}, a, b)));
  const auto sums =
    Dots::template MulAdd<32>(Dots::template MulAdd<32>({}, u, b), u, a);
  ASSERT_EQ(mul_add, Sum(Dots::template Widen<32>(sums)));
}

TEST(simd_test, dot_policies_add_every_product) {
  std::mt19937 gen{8};
  for (int rep = 0; rep != 1000; ++rep) {
    CheckDots<simd::PairDots>(gen);
#if defined(__aarch64__)
    if (HasDotprod()) {
      CheckDots<simd::QuadDots>(gen);
    }
#endif
  }
}

TEST(simd_test, reduce_add_sums_every_lane) {
  std::mt19937 gen{5};
  std::uniform_int_distribution<int> i32{-1'000'000, 1'000'000};
  for (int rep = 0; rep != 1000; ++rep) {
    const auto v4 = Random<simd::I32x4>(gen, i32);
    const auto v8 = Random<simd::I32x8>(gen, i32);
    ASSERT_EQ(Sum(v4), simd::ReduceAdd(v4));
    ASSERT_EQ(Sum(v8), simd::ReduceAdd(v8));
  }
  const simd::F32x8 v{1.f, 2.f, 4.f, 8.f, 16.f, 32.f, 64.f, 128.f};
  ASSERT_EQ(255.f, simd::ReduceAdd(v));
  const simd::F32x8 order{1e8f, 1.f, -1e8f, 1.f, 0.f, 0.f, 0.f, 0.f};
  ASSERT_EQ((1e8f + -1e8f) + (1.f + 1.f), simd::ReduceAdd(order));
}

template<typename V>
void CheckReduceAdd4(std::mt19937& gen) {
  std::uniform_real_distribution<float> mantissa{-1.f, 1.f};
  std::uniform_int_distribution<int> exponent{-24, 24};
  std::array<V, 4> v;
  for (auto& x : v) {
    for (size_t i = 0; i != simd::kLanes<V>; ++i) {
      x[i] = std::ldexp(mantissa(gen), exponent(gen));
    }
  }
  const auto got = simd::ReduceAdd4(v[0], v[1], v[2], v[3]);
  for (size_t k = 0; k != 4; ++k) {
    ASSERT_EQ(simd::ReduceAdd(v[k]), got[k]) << simd::kLanes<V> << " " << k;
  }
}

TEST(simd_test, reduce_add4_matches_reduce_add_bit_for_bit) {
  std::mt19937 gen{8};
  for (int rep = 0; rep != 1000; ++rep) {
    CheckReduceAdd4<simd::F32x4>(gen);
    CheckReduceAdd4<simd::F32x8>(gen);
    CheckReduceAdd4<simd::F32x16>(gen);
  }
}

TEST(simd_test, gather_reads_every_index) {
  std::vector<uint32_t> table(1024);
  for (uint32_t i = 0; i != table.size(); ++i) {
    table[i] = i * 2654435761U;
  }
  std::mt19937 gen{6};
  std::uniform_int_distribution<int> at{0, 1023};
  for (int rep = 0; rep != 1000; ++rep) {
    const auto index = Random<simd::I32x8>(gen, at);
    const auto got = simd::Gather(table.data(), index);
    for (size_t i = 0; i != 8; ++i) {
      ASSERT_EQ(table[static_cast<size_t>(index[i])], got[i]);
    }
  }
}

TEST(simd_test, permute_moves_every_lane) {
  const simd::U32x8 lanes{10, 11, 12, 13, 14, 15, 16, 17};
  std::mt19937 gen{7};
  std::uniform_int_distribution<int> lane{0, 7};
  for (int rep = 0; rep != 1000; ++rep) {
    const auto index = Random<simd::U32x8>(gen, lane);
    const auto got = simd::Permute(lanes, index);
    for (size_t i = 0; i != 8; ++i) {
      ASSERT_EQ(lanes[index[i]], got[i]);
    }
  }
}

TEST(simd_test, halves_and_join_round_trip) {
  const simd::I32x8 v{1, 2, 3, 4, 5, 6, 7, 8};
  const auto halves = simd::Halves(v);
  ASSERT_EQ(1, halves[0][0]);
  ASSERT_EQ(4, halves[0][3]);
  ASSERT_EQ(5, halves[1][0]);
  ASSERT_EQ(8, halves[1][3]);
  const auto joined = simd::Join(halves[0], halves[1]);
  for (size_t i = 0; i != 8; ++i) {
    ASSERT_EQ(v[i], joined[i]);
  }
}
