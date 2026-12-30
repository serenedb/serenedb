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

#include <absl/cleanup/cleanup.h>
#include <fast_float/fast_float.h>

#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <vector>

#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::NumberText;

void CheckWriters(auto check) {
  ASSERT_NO_FATAL_FAILURE(check(NumberText::Portable{}));
#if DUCKDB_NUMBER_TEXT_SIMD
  ASSERT_NO_FATAL_FAILURE(check(NumberText::Tree{}));
  ASSERT_NO_FATAL_FAILURE(check(NumberText::Mixed{}));
#endif
#if defined(__x86_64__)
  // x86 builds include IFMA writers even on CPUs that cannot execute them.
  if (irs::HasAvx512Ifma()) {
    ASSERT_NO_FATAL_FAILURE(check(NumberText::Ifma{}));
    ASSERT_NO_FATAL_FAILURE(check(NumberText::IfmaMixed{}));
  }
#endif
}

void CheckChosenWriter(auto check) {
  const auto features = irs::gCpuFeatures;
  const absl::Cleanup restore = [&] { irs::gCpuFeatures = features; };
  for (const auto& chosen_by : {features, irs::CpuFeatures{}}) {
    irs::gCpuFeatures = chosen_by;
    ASSERT_NO_FATAL_FAILURE(check(NumberText{}));
  }
}

std::vector<uint64_t> EdgeValues(size_t count = 5 + 20 * 6 + 64 * 2 + 200000) {
  constexpr auto kMax = std::numeric_limits<uint64_t>::max();
  std::vector<uint64_t> values;
  values.reserve(count);
  values.insert(values.end(), {0, 1, 9, kMax, kMax - 1});
  uint64_t power = 1;
  for (int32_t digits = 0; digits < 20; ++digits) {
    for (uint64_t delta = 0; delta < 3; ++delta) {
      values.push_back(power + delta);
      values.push_back(power - delta);
    }
    power *= 10;
  }
  for (int32_t bit = 0; bit < 64; ++bit) {
    const auto value = uint64_t{1} << bit;
    values.push_back(value);
    values.push_back(value - 1);
  }
  std::mt19937_64 rng{7};
  while (values.size() < count) {
    values.push_back(rng() >> (rng() % 64));
  }
  return values;
}

std::vector<__int128> WideEdgeValues() {
  std::vector<__int128> values;
  values.reserve(39 * 10 + 127 * 3 + 2 + 100000);
  __int128 power = 1;
  for (int32_t digits = 0; digits <= 38; ++digits) {
    if (digits > 0) {
      power *= 10;
    }
    for (int32_t delta = -2; delta <= 2; ++delta) {
      values.push_back(power + delta);
      values.push_back(-(power + delta));
    }
  }
  for (int32_t bit = 0; bit < 127; ++bit) {
    const auto value = __int128{1} << bit;
    values.push_back(value);
    values.push_back(value - 1);
    values.push_back(-value);
  }
  values.push_back(std::numeric_limits<__int128>::max());
  values.push_back(std::numeric_limits<__int128>::min());
  std::mt19937_64 rng{13};
  for (int32_t i = 0; i < 100000; ++i) {
    const auto bits = rng() % 128;
    const auto high = static_cast<unsigned __int128>(rng()) << 64;
    const auto value = (high | rng()) >> (127 - bits);
    values.push_back(static_cast<__int128>(rng() % 2 ? value : 0 - value));
  }
  return values;
}

std::string_view ExpectedInteger(auto value, char (&buffer)[32]) {
  const auto result = std::to_chars(buffer, buffer + sizeof(buffer), value);
  EXPECT_EQ(result.ec, std::errc{});
  return {buffer, result.ptr};
}

std::string_view ExpectedWide(unsigned __int128 value, char (&buffer)[40]) {
  auto* end = buffer + sizeof(buffer);
  auto* start = end;
  do {
    *--start = static_cast<char>('0' + value % 10);
    value /= 10;
  } while (value);
  return {start, end};
}

void ExpectedDecimal(std::string& expected, std::string_view digits,
                     bool negative, uint8_t scale) {
  expected.clear();
  if (negative) {
    expected += '-';
  }
  if (digits.size() <= scale) {
    expected.append(scale + 1 - digits.size(), '0');
  }
  expected.append(digits);
  if (scale > 0) {
    expected.insert(expected.end() - scale, '.');
  }
}

void CheckExact(size_t size, std::string_view expected, auto write) {
  char buffer[64];
  std::memset(buffer, '#', sizeof(buffer));
  auto* start = buffer + 16;
  ASSERT_EQ(write(start) - start, static_cast<std::ptrdiff_t>(size));
  ASSERT_EQ(std::string_view(start, size), expected);
  ASSERT_EQ(std::string_view(buffer, 16).find_first_not_of('#'),
            std::string_view::npos);
  ASSERT_EQ(std::string_view(start + size, buffer + sizeof(buffer))
              .find_first_not_of('#'),
            std::string_view::npos);
}

TEST(NumberTextTest, ExactLengthDecimals) {
  constexpr auto kBound = NumberText::POW10[18] - 1;
  const auto values = EdgeValues(4000);
  const auto check = [&]<typename Writer>(Writer) {
    std::string expected;
    expected.reserve(21);
    char buffer[40];
    for (const auto raw : values) {
      const auto magnitude = static_cast<int64_t>(raw % kBound);
      const auto digits = ExpectedWide(magnitude, buffer);
      for (uint8_t scale = 0; scale <= 18; ++scale) {
        for (const auto value : {magnitude, -magnitude}) {
          ExpectedDecimal(expected, digits, value < 0, scale);
          const auto size = NumberText::DecimalSize(value, scale);
          ASSERT_NO_FATAL_FAILURE(CheckExact(size, expected, [&](char* out) {
            return NumberText::WriteDecimalWith<Writer>(value, scale, out);
          }));
        }
      }
    }
  };
  CheckWriters(check);
  check(NumberText::Default{});
}

TEST(NumberTextTest, IntegersMatchToChars) {
  const auto values = EdgeValues();
  char buffer[NumberText::SLACK];
  char reference[32];
  const auto check = [&]<typename Writer>(Writer) {
    for (const auto value : values) {
      const auto expected = ExpectedInteger(value, reference);
      auto* end = Writer::WriteUnsigned(value, buffer);
      ASSERT_EQ(std::string_view(buffer, end), expected);
      const auto digits = NumberText::Digits(value);
      ASSERT_NO_FATAL_FAILURE(CheckExact(digits, expected, [&](char* out) {
        return Writer::WriteUnsignedExact(value, digits, out);
      }));

      const auto signed_value = static_cast<int64_t>(value);
      const auto signed_expected = ExpectedInteger(signed_value, reference);
      end = Writer::WriteSigned(signed_value, buffer);
      ASSERT_EQ(std::string_view(buffer, end), signed_expected);
      if (signed_value >= 0) {
        end =
          NumberText::NonNegative<Writer>::WriteSigned(signed_value, buffer);
        ASSERT_EQ(std::string_view(buffer, end), signed_expected);
      }
    }
  };
  CheckWriters(check);
  check(NumberText::Default{});
  for (const auto value : values) {
    auto* end = NumberText::WriteUnsigned(value, buffer);
    ASSERT_EQ(std::string_view(buffer, end), ExpectedInteger(value, reference));
    const auto signed_value = static_cast<int64_t>(value);
    end = NumberText::WriteSigned(signed_value, buffer);
    ASSERT_EQ(std::string_view(buffer, end),
              ExpectedInteger(signed_value, reference));
  }
}

TEST(NumberTextTest, SixteenDigits) {
  const auto values = EdgeValues();
  CheckWriters([&]<typename Writer>(Writer) {
    char reference[32];
    for (auto value : values) {
      value %= 10000000000000000ULL;
      const auto digits = ExpectedInteger(value, reference);
      std::array<char, 16> padded;
      const auto zeros = padded.size() - digits.size();
      std::memset(padded.data(), '0', zeros);
      std::memcpy(padded.data() + zeros, digits.data(), digits.size());
      const auto high = value / 100000000;
      const auto low = value % 100000000;
      ASSERT_EQ(std::bit_cast<decltype(padded)>(Writer::SixteenDigits(value)),
                padded);
      ASSERT_EQ(
        std::bit_cast<decltype(padded)>(Writer::SixteenDigits(high, low)),
        padded);
      int32_t significant = -1;
      const auto text = Writer::SixteenDigits(high, low, significant);
      ASSERT_EQ(std::bit_cast<decltype(padded)>(text), padded);
      const std::string_view expected{padded.data(), padded.size()};
      const auto last = expected.find_last_not_of('0');
      ASSERT_EQ(significant, last == std::string_view::npos
                               ? 0
                               : static_cast<int32_t>(last + 1));
    }
  });
}

TEST(NumberTextTest, WideIntegersAndDecimals) {
  constexpr auto kLimit =
    static_cast<__int128>(duckdb::number_text_digits::WIDE_POWERS.value[38]);
  const auto values = WideEdgeValues();
  const auto check = [&]<typename Writer>(Writer) {
    char buffer[NumberText::SLACK];
    char reference[40];
    std::string expected;
    expected.reserve(41);
    for (const auto value : values) {
      const auto bits = static_cast<unsigned __int128>(value);
      const auto upper = static_cast<uint64_t>(bits >> 64);
      const auto lower = static_cast<uint64_t>(bits);
      const duckdb::hugeint_t huge{static_cast<int64_t>(upper), lower};
      const auto unsigned_digits = ExpectedWide(bits, reference);
      auto* unsigned_end = [&] {
        if constexpr (std::is_same_v<Writer, NumberText>) {
          return NumberText::WriteUnsigned(duckdb::uhugeint_t{upper, lower},
                                           buffer);
        } else {
          return NumberText::WriteUnsignedWith<Writer>(
            {.upper = upper, .lower = lower}, buffer);
        }
      }();
      ASSERT_EQ(std::string_view(buffer, unsigned_end), unsigned_digits);

      const auto digits =
        value < 0 ? ExpectedWide(0 - bits, reference) : unsigned_digits;
      ExpectedDecimal(expected, digits, value < 0, 0);
      if constexpr (std::is_same_v<Writer, NumberText>) {
        auto* end = NumberText::WriteSigned(huge, buffer);
        ASSERT_EQ(std::string_view(buffer, end), expected);
      } else {
        auto* end = NumberText::WriteSignedWith<Writer>(huge, buffer);
        ASSERT_EQ(std::string_view(buffer, end), expected);
        if (value >= kLimit || value <= -kLimit) {
          continue;
        }
        for (uint8_t scale = 0; scale <= 38; ++scale) {
          ExpectedDecimal(expected, digits, value < 0, scale);
          end = NumberText::WriteDecimalWith<Writer>(huge, scale, buffer);
          ASSERT_EQ(std::string_view(buffer, end), expected) << +scale;
          ASSERT_EQ(NumberText::DecimalSize(huge, scale), expected.size())
            << +scale;
        }
      }
    }
  };
  CheckWriters(check);
  CheckChosenWriter(check);
}

TEST(NumberTextTest, Parts) {
  constexpr uint64_t kPartEnd = 10'000'000'000'000'000'000u;
  const auto check = [&]<typename Writer>(Writer) {
    std::mt19937_64 rng{19};
    std::string expected;
    std::string actual;
    char reference[32];
    for (size_t count = 1; count != 40; ++count) {
      for (int32_t round = 0; round != 50; ++round) {
        std::vector<uint64_t> parts(count);
        for (auto& part : parts) {
          part = rng() % kPartEnd >> (round % 2 * (rng() % 64));
        }
        if (round % 5 == 0) {
          parts[rng() % count] = kPartEnd - 1;
          parts[rng() % count] = 0;
        }
        expected = ExpectedInteger(parts.back(), reference);
        for (auto i = count - 1; i-- > 0;) {
          const auto digits = ExpectedInteger(parts[i], reference);
          expected.append(NumberText::PART_DIGITS - digits.size(), '0');
          expected += digits;
        }
        actual.resize(count * NumberText::PART_DIGITS + NumberText::SLACK);
        const auto* const end = [&] {
          if constexpr (std::is_same_v<Writer, NumberText>) {
            return NumberText::WriteParts(parts, actual.data());
          } else {
            return NumberText::WritePartsWith<Writer>(parts, actual.data());
          }
        }();
        actual.resize(static_cast<size_t>(end - actual.data()));
        ASSERT_EQ(expected, actual);
      }
    }
  };
  CheckWriters(check);
  CheckChosenWriter(check);
}

template<typename T, size_t N>
NumberText::IntegerChoice CheckBatch(const std::array<T, N>& values) {
  const auto choice = NumberText::ChooseIntegers<T>(
    values.size(), [&](size_t i) { return values[i]; });
  std::string expected;
  expected.reserve(N * 21);
  char reference[32];
  for (const auto value : values) {
    expected.append(ExpectedInteger(value, reference));
    expected += ',';
  }
  const auto check = [&]<typename Writer>(Writer) {
    std::string actual;
    actual.reserve(expected.size());
    char buffer[NumberText::SLACK];
    for (const auto value : values) {
      if constexpr (std::is_signed_v<T>) {
        actual.append(buffer, Writer::WriteSigned(value, buffer));
      } else {
        actual.append(buffer, Writer::WriteUnsigned(value, buffer));
      }
      actual += ',';
    }
    EXPECT_EQ(actual, expected);
  };
  CheckChosenWriter([&](NumberText) {
    for (const bool mixed : {false, true}) {
      for (const bool non_negative : {false, choice.non_negative}) {
        NumberText::WithIntegers<T>(
          {.mixed = mixed, .non_negative = non_negative}, check);
      }
    }
  });
  return choice;
}

TEST(NumberTextTest, BatchWriterFollowsDigitLengthsAndSigns) {
  std::array<int64_t, 100> uniform;
  uniform.fill(123456);
  std::array<int64_t, 100> alternating;
  for (size_t i = 0; i < alternating.size(); ++i) {
    alternating[i] = i % 2 ? 7 : 1234567890123;
  }
  auto with_negative = uniform;
  with_negative.back() = -5;

  auto uniform_choice = CheckBatch(uniform);
  ASSERT_FALSE(uniform_choice.mixed);
  ASSERT_TRUE(uniform_choice.non_negative);
  const auto alternating_choice = CheckBatch(alternating);
  ASSERT_TRUE(alternating_choice.mixed);
  const auto negative_choice = CheckBatch(with_negative);
  ASSERT_FALSE(negative_choice.non_negative);
  uniform_choice.Merge(negative_choice);
  ASSERT_FALSE(uniform_choice.non_negative);
  uniform_choice.Merge(alternating_choice);
  ASSERT_TRUE(uniform_choice.mixed);

  CheckBatch(
    std::array<uint64_t, 4>{0, 9, 10, std::numeric_limits<uint64_t>::max()});
  CheckBatch(std::array<int8_t, 5>{-128, -1, 0, 1, 127});
  CheckBatch(std::array<int8_t, 5>{0, 1, 9, 10, 127});
}

template<typename Form>
void CheckFloatText(auto value, std::string_view expected) {
  char buffer[NumberText::SLACK];
  auto* end = NumberText::WriteFloat<Form>(value, buffer);
  EXPECT_EQ(std::string_view(buffer, end), expected) << value;
}

TEST(NumberTextTest, FloatLayoutNotation) {
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  constexpr auto kNaN = std::numeric_limits<double>::quiet_NaN();
  CheckFloatText<NumberText::Postgres>(1.0, "1");
  CheckFloatText<NumberText::Postgres>(0.1, "0.1");
  CheckFloatText<NumberText::Postgres>(0.0001, "0.0001");
  CheckFloatText<NumberText::Postgres>(1.5e-5, "1.5e-05");
  CheckFloatText<NumberText::Postgres>(1e-7, "1e-07");
  CheckFloatText<NumberText::Postgres>(123456789012345.0, "123456789012345");
  CheckFloatText<NumberText::Postgres>(1e15, "1e+15");
  CheckFloatText<NumberText::Postgres>(1e20, "1e+20");
  CheckFloatText<NumberText::Postgres>(1.25e300, "1.25e+300");
  CheckFloatText<NumberText::Postgres>(-0.0, "-0");
  CheckFloatText<NumberText::Postgres>(kNaN, "NaN");
  CheckFloatText<NumberText::Postgres>(kInfinity, "Infinity");
  CheckFloatText<NumberText::Postgres>(-kInfinity, "-Infinity");
  CheckFloatText<NumberText::Postgres>(0.1f, "0.1");
  CheckFloatText<NumberText::Postgres>(123456.5f, "123456.5");
  CheckFloatText<NumberText::Postgres>(1e6f, "1e+06");
  CheckFloatText<NumberText::Postgres>(16777216.0f, "1.6777216e+07");
  CheckFloatText<NumberText::DuckDB>(1.0, "1");
  CheckFloatText<NumberText::DuckDB>(0.0001, "0.0001");
  CheckFloatText<NumberText::DuckDB>(1e-5, "1e-05");
  CheckFloatText<NumberText::DuckDB>(1234567890123456.0, "1234567890123456");
  CheckFloatText<NumberText::DuckDB>(1e16, "1e+16");
  CheckFloatText<NumberText::DuckDB>(-0.0, "-0");
  CheckFloatText<NumberText::DuckDB>(kNaN, "nan");
  CheckFloatText<NumberText::DuckDB>(-kInfinity, "-inf");
  CheckFloatText<NumberText::DuckDB>(1234567.0f, "1234567");
  CheckFloatText<NumberText::DuckDB>(1e7f, "1e+07");
  CheckFloatText<NumberText::Json>(1.0, "1.0");
  CheckFloatText<NumberText::Json>(-0.0, "-0.0");
  CheckFloatText<NumberText::Json>(0.000001, "0.000001");
  CheckFloatText<NumberText::Json>(1e-7, "1e-7");
  CheckFloatText<NumberText::Json>(1e20, "100000000000000000000.0");
  CheckFloatText<NumberText::Json>(1e21, "1e21");
  CheckFloatText<NumberText::Json>(1.5e300, "1.5e300");
  CheckFloatText<NumberText::Json>(kNaN, R"("NaN")");
  CheckFloatText<NumberText::Json>(kInfinity, R"("Infinity")");
  CheckFloatText<NumberText::Json>(-kInfinity, R"("-Infinity")");
}

template<typename Form, typename T>
void CheckFloatRoundTrip(T value) {
  char buffer[NumberText::SLACK];
  auto* end = NumberText::WriteFloat<Form>(value, buffer);
  // Use SereneDB's numeric parser to require a complete, exact round trip.
  T parsed = 0;
  const auto result = fast_float::from_chars(buffer, end, parsed);
  ASSERT_EQ(result.ec, std::errc{}) << std::string_view(buffer, end);
  ASSERT_EQ(result.ptr - buffer, end - buffer);
  ASSERT_EQ(parsed, value) << std::string_view(buffer, end);
}

TEST(NumberTextTest, FloatLayoutRoundTrips) {
  std::mt19937_64 rng{11};
  for (int32_t i = 0; i < 100000; ++i) {
    const auto value = std::bit_cast<double>(rng());
    if (!std::isfinite(value)) {
      continue;
    }
    CheckFloatRoundTrip<NumberText::Postgres>(value);
    CheckFloatRoundTrip<NumberText::DuckDB>(value);
    CheckFloatRoundTrip<NumberText::Json>(value);
    const auto single = static_cast<float>(value);
    if (std::isfinite(single)) {
      CheckFloatRoundTrip<NumberText::Postgres>(single);
      CheckFloatRoundTrip<NumberText::DuckDB>(single);
    }
  }
}

}  // namespace
