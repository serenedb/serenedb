////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/zone_lut_cache.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/values/serialize.hpp"

namespace {

using irs::pg::VarFormat;

constexpr duckdb::idx_t kRows = 300;
constexpr duckdb::idx_t kLongStringRow = 5;
constexpr duckdb::idx_t kLongBlobRow = 7;

constexpr std::string_view kStrings[] = {
  "",
  "plain",
  "with\ttab",
  "new\nline",
  "carriage\rreturn",
  "quote\"inside",
  "back\\slash",
  "\\.",
  "\\N",
  "NULL",
  "a,b",
  "-1",
  "pipe|pipe",
  "dot.dot",
  "a string longer than twelve bytes",
  "\xc3\xbcnic\xc3\xb6\x64\x65",
  "\b\f\v",
};

constexpr std::string_view kJson[] = {
  R"({"a": 1, "b": [true, null]})",
  "[1, 2.5, \"x\"]",
  "\"str\\\"ing\"",
  "null",
  "{}",
};

constexpr std::string_view kPgCopyHeader{
  "PGCOPY\n\xFF\r\n\0"
  "\0\0\0\0"
  "\0\0\0\0",
  19};

std::vector<duckdb::LogicalType> Types() {
  using duckdb::LogicalType;
  return {
    LogicalType::BOOLEAN,        LogicalType::TINYINT,
    LogicalType::SMALLINT,       LogicalType::INTEGER,
    LogicalType::BIGINT,         LogicalType::UTINYINT,
    LogicalType::USMALLINT,      LogicalType::UINTEGER,
    LogicalType::UBIGINT,        LogicalType::HUGEINT,
    LogicalType::FLOAT,          LogicalType::DOUBLE,
    LogicalType::DECIMAL(4, 1),  LogicalType::DECIMAL(9, 2),
    LogicalType::DECIMAL(18, 3), LogicalType::DECIMAL(38, 5),
    LogicalType::DATE,           LogicalType::UUID,
    LogicalType::VARCHAR,        LogicalType::BLOB,
    LogicalType::TIMESTAMP,      LogicalType::TIMESTAMP_TZ,
    LogicalType::INTERVAL,       LogicalType::LIST(LogicalType::INTEGER),
    LogicalType::JSON(),
  };
}

template<typename T>
T Mod(uint64_t bits, int64_t modulus) {
  return static_cast<T>(static_cast<int64_t>(bits) % modulus);
}

duckdb::Value RandomValue(const duckdb::LogicalType& type,
                          std::mt19937_64& rng) {
  if (rng() % 8 == 0) {
    return duckdb::Value(type);
  }
  const auto bits = rng();
  switch (type.id()) {
    using enum duckdb::LogicalTypeId;
    case BOOLEAN:
      return duckdb::Value::BOOLEAN((bits & 1) != 0);
    case TINYINT:
      return duckdb::Value::TINYINT(static_cast<int8_t>(bits));
    case SMALLINT:
      return duckdb::Value::SMALLINT(static_cast<int16_t>(bits));
    case INTEGER:
      return duckdb::Value::INTEGER(static_cast<int32_t>(bits));
    case BIGINT:
      return duckdb::Value::BIGINT(static_cast<int64_t>(bits));
    case UTINYINT:
      return duckdb::Value::UTINYINT(static_cast<uint8_t>(bits));
    case USMALLINT:
      return duckdb::Value::USMALLINT(static_cast<uint16_t>(bits));
    case UINTEGER:
      return duckdb::Value::UINTEGER(static_cast<uint32_t>(bits));
    case UBIGINT:
      return duckdb::Value::UBIGINT(bits);
    case HUGEINT:
      return duckdb::Value::HUGEINT(
        duckdb::hugeint_t{static_cast<int64_t>(rng()), bits});
    case FLOAT: {
      constexpr float kSpecial[] = {
        0.0f,
        -0.0f,
        std::numeric_limits<float>::infinity(),
        -std::numeric_limits<float>::infinity(),
        std::numeric_limits<float>::quiet_NaN(),
        std::numeric_limits<float>::denorm_min(),
        std::numeric_limits<float>::max(),
      };
      if (bits % 4 == 0) {
        return duckdb::Value::FLOAT(
          kSpecial[(bits >> 8) % std::size(kSpecial)]);
      }
      return duckdb::Value::FLOAT(
        static_cast<float>(static_cast<int32_t>(bits)) /
        static_cast<float>((bits >> 40) | 1));
    }
    case DOUBLE: {
      constexpr double kSpecial[] = {
        0.0,
        -0.0,
        std::numeric_limits<double>::infinity(),
        -std::numeric_limits<double>::infinity(),
        std::numeric_limits<double>::quiet_NaN(),
        std::numeric_limits<double>::denorm_min(),
        std::numeric_limits<double>::max(),
      };
      if (bits % 4 == 0) {
        return duckdb::Value::DOUBLE(
          kSpecial[(bits >> 8) % std::size(kSpecial)]);
      }
      return duckdb::Value::DOUBLE(
        static_cast<double>(static_cast<int64_t>(bits)) /
        static_cast<double>((bits >> 30) | 1));
    }
    case DECIMAL: {
      const auto width = duckdb::DecimalType::GetWidth(type);
      const auto scale = duckdb::DecimalType::GetScale(type);
      switch (type.InternalType()) {
        using enum duckdb::PhysicalType;
        case INT16:
          return duckdb::Value::DECIMAL(Mod<int16_t>(bits, 10'000), width,
                                        scale);
        case INT32:
          return duckdb::Value::DECIMAL(Mod<int32_t>(bits, 1'000'000'000),
                                        width, scale);
        case INT64:
          return duckdb::Value::DECIMAL(
            Mod<int64_t>(bits, 1'000'000'000'000'000'000), width, scale);
        default:
          return duckdb::Value::DECIMAL(
            duckdb::hugeint_t{static_cast<int64_t>(rng()) >> 2, bits}, width,
            scale);
      }
    }
    case DATE:
      if (bits % 16 == 0) {
        return duckdb::Value::DATE(bits % 32 == 0
                                     ? duckdb::date_t::infinity()
                                     : duckdb::date_t::ninfinity());
      }
      return duckdb::Value::DATE(
        duckdb::date_t{Mod<int32_t>(bits, 4'000'000) - 1'000'000});
    case UUID:
      return duckdb::Value::UUID(
        duckdb::hugeint_t{static_cast<int64_t>(rng()), bits});
    case VARCHAR:
      if (type.IsJSONType()) {
        return duckdb::Value{std::string{kJson[bits % std::size(kJson)]}}
          .DefaultCastAs(type);
      }
      return duckdb::Value{std::string{kStrings[bits % std::size(kStrings)]}};
    case BLOB: {
      std::string bytes(bits % 40, '\0');
      for (auto& byte : bytes) {
        byte = static_cast<char>(rng());
      }
      return duckdb::Value::BLOB_RAW(bytes);
    }
    case TIMESTAMP:
      if (bits % 16 == 0) {
        return duckdb::Value::TIMESTAMP(duckdb::timestamp_t::infinity());
      }
      return duckdb::Value::TIMESTAMP(duckdb::timestamp_t{
        Mod<int64_t>(bits, 400'000'000'000'000'000) - 60'000'000'000'000'000});
    case TIMESTAMP_TZ:
      if (bits % 16 == 0) {
        return duckdb::Value::TIMESTAMPTZ(
          duckdb::timestamp_tz_t{duckdb::timestamp_t::ninfinity()});
      }
      if (bits % 16 == 1) {
        return duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{
          Mod<int64_t>(bits >> 4, 9'000'000'000'000'000'000)});
      }
      return duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{
        Mod<int64_t>(bits, 4'000'000'000'000'000) - 600'000'000'000'000});
    case INTERVAL:
      return duckdb::Value::INTERVAL(Mod<int32_t>(bits, 1000),
                                     Mod<int32_t>(bits >> 16, 100),
                                     Mod<int64_t>(bits >> 8, 100'000'000'000));
    case LIST: {
      std::vector<duckdb::Value> items;
      for (auto i = bits % 4; i > 0; --i) {
        items.push_back(
          rng() % 4 == 0 ? duckdb::Value{duckdb::LogicalType::INTEGER}
                         : duckdb::Value::INTEGER(static_cast<int32_t>(rng())));
      }
      return duckdb::Value::LIST(duckdb::LogicalType::INTEGER,
                                 std::move(items));
    }
    default:
      ADD_FAILURE() << "no generator for " << type.ToString();
      return duckdb::Value(type);
  }
}

std::string Collect(const sdb::message::Buffer& buffer) {
  std::string bytes;
  for (const auto piece : buffer.Written()) {
    bytes.append(reinterpret_cast<const char*>(piece.data()), piece.size());
  }
  return bytes;
}

std::string Difference(std::string_view expected, std::string_view actual) {
  size_t at = 0;
  while (at < expected.size() && at < actual.size() &&
         expected[at] == actual[at]) {
    ++at;
  }
  if (at == expected.size() && at == actual.size()) {
    return {};
  }
  const auto around = [&](std::string_view s) {
    const auto from = at < 16 ? 0 : at - 16;
    return absl::CEscape(s.substr(from, 48));
  };
  return absl::StrCat("sizes ", expected.size(), " vs ", actual.size(),
                      ", first difference at ", at, ": expected '",
                      around(expected), "', actual '", around(actual), "'");
}

struct Case {
  duckdb::Value value;
  std::optional<std::string> utc;
  std::optional<std::string> berlin;
};

Case Same(duckdb::Value value, std::string text) {
  return {std::move(value), text, text};
}

Case Zoned(int64_t micros, std::string utc, std::string berlin) {
  return {duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{micros}),
          std::move(utc), std::move(berlin)};
}

std::vector<Case> Cases(const duckdb::LogicalType& type) {
  using duckdb::Value;
  std::vector<Case> cases;
  switch (type.id()) {
    using enum duckdb::LogicalTypeId;
    case BOOLEAN:
      cases = {Same(Value::BOOLEAN(true), "t"),
               Same(Value::BOOLEAN(false), "f")};
      break;
    case TINYINT:
      cases = {Same(Value::TINYINT(0), "0"), Same(Value::TINYINT(-128), "-128"),
               Same(Value::TINYINT(127), "127"),
               Same(Value::TINYINT(-1), "-1")};
      break;
    case SMALLINT:
      cases = {Same(Value::SMALLINT(-32768), "-32768"),
               Same(Value::SMALLINT(32767), "32767"),
               Same(Value::SMALLINT(7), "7")};
      break;
    case INTEGER:
      cases = {
        Same(Value::INTEGER(std::numeric_limits<int32_t>::min()),
             "-2147483648"),
        Same(Value::INTEGER(std::numeric_limits<int32_t>::max()), "2147483647"),
        Same(Value::INTEGER(0), "0"), Same(Value::INTEGER(-1), "-1")};
      break;
    case BIGINT:
      cases = {Same(Value::BIGINT(std::numeric_limits<int64_t>::min()),
                    "-9223372036854775808"),
               Same(Value::BIGINT(std::numeric_limits<int64_t>::max()),
                    "9223372036854775807"),
               Same(Value::BIGINT(42), "42")};
      break;
    case UTINYINT:
      cases = {Same(Value::UTINYINT(0), "0"),
               Same(Value::UTINYINT(255), "255")};
      break;
    case USMALLINT:
      cases = {Same(Value::USMALLINT(65535), "65535"),
               Same(Value::USMALLINT(1), "1")};
      break;
    case UINTEGER:
      cases = {Same(Value::UINTEGER(4294967295U), "4294967295"),
               Same(Value::UINTEGER(0), "0")};
      break;
    case UBIGINT:
      cases = {Same(Value::UBIGINT(std::numeric_limits<uint64_t>::max()),
                    "18446744073709551615"),
               Same(Value::UBIGINT(1), "1")};
      break;
    case HUGEINT:
      cases = {
        Same(Value::HUGEINT(
               duckdb::hugeint_t{std::numeric_limits<int64_t>::min(), 0}),
             "-170141183460469231731687303715884105728"),
        Same(Value::HUGEINT(
               duckdb::hugeint_t{std::numeric_limits<int64_t>::max(),
                                 std::numeric_limits<uint64_t>::max()}),
             "170141183460469231731687303715884105727"),
        Same(Value::HUGEINT(
               duckdb::hugeint_t{-1, std::numeric_limits<uint64_t>::max()}),
             "-1"),
        Same(Value::HUGEINT(duckdb::hugeint_t{1, 0}), "18446744073709551616"),
        Same(Value::HUGEINT(duckdb::hugeint_t{0, 0}), "0")};
      break;
    case FLOAT:
      cases = {
        Same(Value::FLOAT(0.0f), "0"),
        Same(Value::FLOAT(-0.0f), "-0"),
        Same(Value::FLOAT(std::numeric_limits<float>::infinity()), "Infinity"),
        Same(Value::FLOAT(-std::numeric_limits<float>::infinity()),
             "-Infinity"),
        Same(Value::FLOAT(std::numeric_limits<float>::quiet_NaN()), "NaN"),
        Same(Value::FLOAT(std::numeric_limits<float>::denorm_min()),
             "1.4013e-45"),
        Same(Value::FLOAT(std::numeric_limits<float>::max()), "3.40282e+38"),
        Same(Value::FLOAT(-std::numeric_limits<float>::max()), "-3.40282e+38"),
        Same(Value::FLOAT(1.5f), "1.5"),
        Same(Value::FLOAT(-7.25f), "-7.25"),
        Same(Value::FLOAT(0.1f), "0.1"),
        Same(Value::FLOAT(1.0f / 3.0f), "0.333333"),
        Same(Value::FLOAT(123456789.0f), "1.23457e+08"),
        Same(Value::FLOAT(1e-5f), "1e-05"),
      };
      break;
    case DOUBLE:
      cases = {
        Same(Value::DOUBLE(0.0), "0"),
        Same(Value::DOUBLE(-0.0), "-0"),
        Same(Value::DOUBLE(std::numeric_limits<double>::infinity()),
             "Infinity"),
        Same(Value::DOUBLE(-std::numeric_limits<double>::infinity()),
             "-Infinity"),
        Same(Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()), "NaN"),
        Same(Value::DOUBLE(std::numeric_limits<double>::denorm_min()),
             "4.94065645841247e-324"),
        Same(Value::DOUBLE(std::numeric_limits<double>::max()),
             "1.79769313486232e+308"),
        Same(Value::DOUBLE(1.5), "1.5"),
        Same(Value::DOUBLE(-7.25), "-7.25"),
        Same(Value::DOUBLE(0.1), "0.1"),
        Same(Value::DOUBLE(1.0 / 3.0), "0.333333333333333"),
        Same(Value::DOUBLE(1e300), "1e+300"),
        Same(Value::DOUBLE(123456789012345678.0), "1.23456789012346e+17"),
        Same(Value::DOUBLE(2.5e-10), "2.5e-10"),
      };
      break;
    case DECIMAL: {
      const auto width = duckdb::DecimalType::GetWidth(type);
      const auto scale = duckdb::DecimalType::GetScale(type);
      switch (type.InternalType()) {
        using enum duckdb::PhysicalType;
        case INT16:
          cases = {Same(Value::DECIMAL(int16_t{0}, width, scale), "0.0"),
                   Same(Value::DECIMAL(int16_t{9999}, width, scale), "999.9"),
                   Same(Value::DECIMAL(int16_t{-9999}, width, scale), "-999.9"),
                   Same(Value::DECIMAL(int16_t{-5}, width, scale), "-0.5"),
                   Same(Value::DECIMAL(int16_t{10}, width, scale), "1.0")};
          break;
        case INT32:
          cases = {Same(Value::DECIMAL(int32_t{123456789}, width, scale),
                        "1234567.89"),
                   Same(Value::DECIMAL(int32_t{-1}, width, scale), "-0.01"),
                   Same(Value::DECIMAL(int32_t{0}, width, scale), "0.00"),
                   Same(Value::DECIMAL(int32_t{999999999}, width, scale),
                        "9999999.99")};
          break;
        case INT64:
          cases = {
            Same(Value::DECIMAL(int64_t{999'999'999'999'999'999}, width, scale),
                 "999999999999999.999"),
            Same(Value::DECIMAL(int64_t{-1000}, width, scale), "-1.000"),
            Same(Value::DECIMAL(int64_t{5}, width, scale), "0.005")};
          break;
        default:
          cases = {Same(Value::DECIMAL(duckdb::hugeint_t{0x4b3b4ca85a86c47a,
                                                         0x098a223fffffffff},
                                       width, scale),
                        "999999999999999999999999999999999.99999"),
                   Same(Value::DECIMAL(duckdb::hugeint_t{-0x4b3b4ca85a86c47b,
                                                         0xf675ddc000000001},
                                       width, scale),
                        "-999999999999999999999999999999999.99999"),
                   Same(Value::DECIMAL(duckdb::hugeint_t{-123}, width, scale),
                        "-0.00123"),
                   Same(Value::DECIMAL(duckdb::hugeint_t{0}, width, scale),
                        "0.00000")};
          break;
      }
      break;
    }
    case DATE:
      cases = {
        Same(Value::DATE(duckdb::date_t{10957}), "2000-01-01"),
        Same(Value::DATE(duckdb::date_t{0}), "1970-01-01"),
        Same(Value::DATE(duckdb::date_t{-1}), "1969-12-31"),
        Same(Value::DATE(duckdb::date_t{19782}), "2024-02-29"),
        Same(Value::DATE(duckdb::date_t{2999975}), "10183-08-27"),
        Same(Value::DATE(duckdb::date_t::infinity()), "infinity"),
        Same(Value::DATE(duckdb::date_t::ninfinity()), "-infinity"),
      };
      break;
    case UUID:
      for (const auto* uuid : {"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
                               "123e4567-e89b-12d3-a456-426614174000",
                               "00000000-0000-0000-0000-000000000000",
                               "ffffffff-ffff-ffff-ffff-ffffffffffff"}) {
        cases.push_back(Same(Value::UUID(std::string{uuid}), uuid));
      }
      break;
    case VARCHAR:
      if (type.IsJSONType()) {
        for (const auto json : kJson) {
          cases.push_back(Same(Value{std::string{json}}.DefaultCastAs(type),
                               std::string{json}));
        }
      } else {
        for (const auto string : kStrings) {
          cases.push_back(
            Same(Value{std::string{string}}, std::string{string}));
        }
      }
      break;
    case BLOB:
      cases = {
        Same(Value::BLOB_RAW(std::string{}), "\\x"),
        Same(Value::BLOB_RAW(std::string{"\0\1\xff", 3}), "\\x0001ff"),
        Same(Value::BLOB_RAW(std::string{"\\"}), "\\x5c"),
        Same(Value::BLOB_RAW(std::string{"abc"}), "\\x616263"),
      };
      break;
    case TIMESTAMP:
      cases = {
        Same(Value::TIMESTAMP(duckdb::timestamp_t{0}), "1970-01-01 00:00:00"),
        Same(Value::TIMESTAMP(duckdb::timestamp_t{946684800123456}),
             "2000-01-01 00:00:00.123456"),
        Same(Value::TIMESTAMP(duckdb::timestamp_t{1500}),
             "1970-01-01 00:00:00.0015"),
        Same(Value::TIMESTAMP(duckdb::timestamp_t{-2147483648000000}),
             "1901-12-13 20:45:52"),
        Same(Value::TIMESTAMP(duckdb::timestamp_t{-59976590399500000}),
             "0069-06-01 12:00:00.5"),
        Same(Value::TIMESTAMP(duckdb::timestamp_t{277712941600000000}),
             "10770-05-17 03:46:40"),
        Same(Value::TIMESTAMP(duckdb::timestamp_t{-1}),
             "1969-12-31 23:59:59.999999"),
        Same(Value::TIMESTAMP(duckdb::timestamp_t::infinity()), "infinity"),
        Same(Value::TIMESTAMP(duckdb::timestamp_t::ninfinity()), "-infinity"),
      };
      break;
    case TIMESTAMP_TZ:
      cases = {
        Zoned(0, "1970-01-01 00:00:00+00", "1970-01-01 01:00:00+01"),
        Zoned(1593604800500000, "2020-07-01 12:00:00.5+00",
              "2020-07-01 14:00:00.5+02"),
        Zoned(1579131000000001, "2020-01-15 23:30:00.000001+00",
              "2020-01-16 00:30:00.000001+01"),
        Zoned(-5351616000000000, "1800-06-01 00:00:00+00",
              "1800-06-01 00:53:28+00:53:28"),
        Zoned(6249223180800000000, "200000-01-01 00:00:00+00",
              "200000-01-01 01:00:00+01"),
        Zoned(-776484000000000, "1945-05-24 22:00:00+00",
              "1945-05-25 01:00:00+03"),
        Zoned(-1693699200000000, "1916-05-01 00:00:00+00",
              "1916-05-01 02:00:00+02"),
        Same(Value::TIMESTAMPTZ(
               duckdb::timestamp_tz_t{duckdb::timestamp_t::ninfinity()}),
             "-infinity"),
        Same(Value::TIMESTAMPTZ(
               duckdb::timestamp_tz_t{duckdb::timestamp_t::infinity()}),
             "infinity"),
      };
      break;
    case INTERVAL:
      cases = {
        Same(Value::INTERVAL(0, 0, 0), "00:00:00"),
        Same(Value::INTERVAL(14, 3, 14706789000),
             "1 year 2 mons 3 days 04:05:06.789"),
        Same(Value::INTERVAL(-1, 0, 0), "-1 mons"),
        Same(Value::INTERVAL(0, -2, -3600000000), "-2 days -01:00:00"),
        Same(Value::INTERVAL(999, 99, 99999999999),
             "83 years 3 mons 99 days 27:46:39.999999"),
        Same(Value::INTERVAL(-25, 5, 1),
             "-2 years -1 mons +5 days 00:00:00.000001"),
        Same(Value::INTERVAL(1, 1, 1000000), "1 mon 1 day 00:00:01"),
        Same(Value::INTERVAL(-11, -1, -1), "-11 mons -1 days -00:00:00.000001"),
      };
      break;
    case LIST: {
      const duckdb::LogicalType integer{duckdb::LogicalType::INTEGER};
      cases = {
        Same(Value::LIST(integer, {Value::INTEGER(1), Value{integer},
                                   Value::INTEGER(-3)}),
             "{1,NULL,-3}"),
        Same(Value::LIST(integer, std::vector<Value>{}), "{}"),
        Same(Value::LIST(integer, {Value::INTEGER(2147483647)}),
             "{2147483647}"),
        Same(Value::LIST(integer, {Value{integer}}), "{NULL}"),
      };
      break;
    }
    default:
      ADD_FAILURE() << "no cases for " << type.ToString();
      break;
  }
  cases.push_back({duckdb::Value{type}, std::nullopt, std::nullopt});
  return cases;
}

struct Table {
  std::vector<duckdb::LogicalType> types;
  std::vector<std::vector<Case>> cases;
  std::vector<size_t> regular;
  std::vector<std::vector<size_t>> picks;
  duckdb::DataChunk chunk;
};

std::string HexBytea(std::string_view hex_byte, size_t count) {
  std::string text = "\\x";
  text.reserve(text.size() + hex_byte.size() * count);
  for (size_t i = 0; i < count; ++i) {
    text += hex_byte;
  }
  return text;
}

void FillCases(Table& table, uint64_t seed) {
  std::mt19937_64 rng{seed};
  table.types = Types();
  table.chunk.Initialize(
    duckdb::Allocator::DefaultAllocator(),
    std::vector<duckdb::LogicalType>{table.types.begin(), table.types.end()},
    kRows);
  for (const auto& type : table.types) {
    auto& cases = table.cases.emplace_back(Cases(type));
    const auto regular = table.regular.emplace_back(cases.size());
    auto& picks = table.picks.emplace_back(kRows);
    for (auto& pick : picks) {
      pick = rng() % regular;
    }
    if (type == duckdb::LogicalType::VARCHAR) {
      auto text = std::string(70'000, 'x') + "\t\"\\,|.";
      cases.push_back(Same(duckdb::Value{text}, text));
      picks[kLongStringRow] = regular;
    }
    if (type == duckdb::LogicalType::BLOB) {
      cases.push_back(Same(duckdb::Value::BLOB_RAW(std::string(40'000, '\\')),
                           HexBytea("5c", 40'000)));
      picks[kLongBlobRow] = regular;
    }
    const auto column = table.picks.size() - 1;
    for (duckdb::idx_t row = 0; row < kRows; ++row) {
      table.chunk.data[column].SetValue(row, cases[picks[row]].value);
    }
  }
  table.chunk.SetCardinalityUnsafe(kRows);
}

using Texts = std::vector<std::vector<std::optional<std::string_view>>>;

struct Expectations {
  Texts utc;
  Texts berlin;
};

Expectations TextsOf(const Table& table) {
  Expectations texts;
  texts.utc.resize(table.cases.size());
  texts.berlin.resize(table.cases.size());
  for (size_t column = 0; column < table.cases.size(); ++column) {
    for (const auto pick : table.picks[column]) {
      const auto& item = table.cases[column][pick];
      texts.utc[column].push_back(item.utc);
      texts.berlin[column].push_back(item.berlin);
    }
  }
  return texts;
}

std::string CopyTextField(std::string_view text, char delim) {
  std::string out;
  for (const char c : text) {
    switch (c) {
      case '\b':
        out += "\\b";
        continue;
      case '\f':
        out += "\\f";
        continue;
      case '\n':
        out += "\\n";
        continue;
      case '\r':
        out += "\\r";
        continue;
      case '\t':
        out += "\\t";
        continue;
      case '\v':
        out += "\\v";
        continue;
      default:
        break;
    }
    if (c == '\\' || c == delim) {
      out += '\\';
    }
    out += c;
  }
  return out;
}

std::string CsvField(std::string_view text,
                     const irs::pg::SerializationContext& ctx, bool force) {
  const auto quote = ctx.csv_quote;
  const auto specials =
    absl::StrCat(ctx.copy_delim, std::string_view{&quote, 1}, "\n\r");
  const bool quoted =
    quote != '\0' && (force || text == ctx.copy_null ||
                      (ctx.csv_single_column && text == "\\.") ||
                      text.find_first_of(specials) != std::string_view::npos);
  if (!quoted) {
    return std::string{text};
  }
  std::string out{quote};
  for (const char c : text) {
    if (c == quote || c == ctx.csv_escape) {
      out += ctx.csv_escape;
    }
    out += c;
  }
  out += quote;
  return out;
}

std::string TextField(VarFormat format, std::optional<std::string_view> text,
                      const irs::pg::SerializationContext& ctx) {
  switch (format) {
    case VarFormat::Text: {
      std::string out(4, '\0');
      absl::big_endian::Store32(
        out.data(), text ? static_cast<uint32_t>(text->size()) : UINT32_MAX);
      if (text) {
        out += *text;
      }
      return out;
    }
    case VarFormat::CopyText:
      return text ? CopyTextField(*text, ctx.copy_delim[0]) : ctx.copy_null;
    case VarFormat::CopyCsv:
    case VarFormat::CopyCsvQuoted:
      return text ? CsvField(*text, ctx, format == VarFormat::CopyCsvQuoted)
                  : ctx.copy_null;
    case VarFormat::Binary:
      break;
  }
  ADD_FAILURE() << "binary has no text field";
  return {};
}

std::string Reference(irs::pg::SerializationContext& ctx,
                      std::span<const duckdb::LogicalType> types,
                      std::span<const VarFormat> formats,
                      const duckdb::DataChunk& chunk, const Texts& texts,
                      const irs::pg::RowShape& shape, duckdb::idx_t begin,
                      duckdb::idx_t end) {
  std::vector<irs::pg::SerializationFunction> binary(types.size());
  std::vector<duckdb::RecursiveUnifiedVectorFormat> decoded(types.size());
  for (size_t column = 0; column < types.size(); ++column) {
    if (formats[column] == VarFormat::Binary) {
      binary[column] = irs::pg::GetSerialization(types[column], ctx);
      duckdb::Vector::RecursiveToUnifiedFormat(chunk.data[column],
                                               decoded[column]);
    }
  }
  sdb::message::Buffer out{64, 4096};
  for (auto row = begin; row < end; ++row) {
    sdb::message::Writer writer{out};
    ctx.writer = &writer;
    uint8_t* header = shape.tag != '\0' ? writer.Alloc(5) : nullptr;
    if (row == begin && !shape.first.empty()) {
      writer.Write(shape.first);
    }
    if (shape.field_count) {
      absl::big_endian::Store16(writer.Alloc(2),
                                static_cast<uint16_t>(types.size()));
    }
    if (!shape.before.empty()) {
      writer.Write(shape.before);
    }
    for (size_t column = 0; column < types.size(); ++column) {
      if (column > 0 && shape.delimited) {
        writer.Write(ctx.copy_delim);
      }
      if (binary[column]) {
        binary[column](ctx, decoded[column], row);
      } else {
        writer.Write(TextField(formats[column], texts[column][row], ctx));
      }
    }
    if (!shape.after.empty()) {
      writer.Write(shape.after);
    }
    if (header) {
      header[0] = static_cast<uint8_t>(shape.tag);
      absl::big_endian::Store32(header + 1,
                                static_cast<uint32_t>(writer.Written() - 1));
    }
    writer.Commit(false);
  }
  ctx.writer = nullptr;
  return Collect(out);
}

std::string ByChunk(irs::pg::SerializationContext& ctx,
                    std::span<const duckdb::LogicalType> types,
                    std::span<const VarFormat> formats,
                    const duckdb::DataChunk& chunk,
                    const irs::pg::RowShape& shape, duckdb::idx_t begin,
                    duckdb::idx_t end) {
  sdb::message::Buffer out{64, 4096};
  irs::pg::ChunkSerializer serializer{types, formats, ctx};
  serializer.Write(out, ctx, chunk, begin, end, shape);
  return Collect(out);
}

irs::pg::SerializationContext Context() {
  irs::pg::SerializationContext ctx;
  ctx.bytea_output = irs::pg::ByteaOutput::Hex;
  ctx.caches = std::make_unique<irs::pg::SerializationCaches>();
  return ctx;
}

struct Mode {
  std::string name;
  std::function<void(irs::pg::SerializationContext&)> setup;
  std::function<VarFormat(size_t)> format;
  irs::pg::RowShape shape;
  bool berlin = false;
};

std::vector<Mode> Modes() {
  const auto all = [](VarFormat format) {
    return [format](size_t) { return format; };
  };
  const auto none = [](irs::pg::SerializationContext&) {};
  const auto berlin = [](irs::pg::SerializationContext& ctx) {
    ctx.tz_zone = duckdb::TimestampTzZone::ForTimeZone(
      *duckdb::ICUHelpers::TryGetTimeZone("Europe/Berlin"));
  };
  const auto text = [](char delim, std::string null) {
    return [delim, null](irs::pg::SerializationContext& ctx) {
      irs::pg::SetCopyText(ctx, delim, null);
    };
  };
  const auto csv = [](irs::pg::CopyCsvFormat format) {
    return [format](irs::pg::SerializationContext& ctx) {
      irs::pg::SetCopyCsv(ctx, format);
    };
  };
  return {
    {"data row text",
     none,
     all(VarFormat::Text),
     {.tag = 'D', .field_count = true}},
    {"data row text in a time zone",
     berlin,
     all(VarFormat::Text),
     {.tag = 'D', .field_count = true},
     true},
    {"copy text in a time zone",
     [=](irs::pg::SerializationContext& ctx) {
       berlin(ctx);
       irs::pg::SetCopyText(ctx, ' ', "\\N");
     },
     all(VarFormat::CopyText),
     {.delimited = true, .after = "\n"},
     true},
    {"data row binary",
     none,
     all(VarFormat::Binary),
     {.tag = 'D', .field_count = true}},
    {"data row mixed",
     none,
     [](size_t column) {
       return column % 2 == 0 ? VarFormat::Text : VarFormat::Binary;
     },
     {.tag = 'D', .field_count = true}},
    {"copy binary stdout",
     none,
     all(VarFormat::Binary),
     {.tag = 'd', .field_count = true, .first = kPgCopyHeader}},
    {"copy binary file", none, all(VarFormat::Binary), {.field_count = true}},
    {"copy text tab",
     text('\t', "\\N"),
     all(VarFormat::CopyText),
     {.tag = 'd', .delimited = true, .after = "\n"}},
    {"copy text dash",
     text('-', "\\N"),
     all(VarFormat::CopyText),
     {.delimited = true, .after = "\n"}},
    {"copy text quote",
     text('"', ""),
     all(VarFormat::CopyText),
     {.delimited = true, .after = "\n"}},
    {"copy text separated",
     text(',', "NULL"),
     all(VarFormat::CopyText),
     {.delimited = true, .before = "\n"}},
    {"csv",
     csv({}),
     all(VarFormat::CopyCsv),
     {.delimited = true, .after = "\n"}},
    {"csv backslash escape",
     csv({.delimiter = "|", .escape = '\\', .null_str = "NULL"}),
     all(VarFormat::CopyCsv),
     {.tag = 'd', .delimited = true, .after = "\r\n"}},
    {"csv dot delimiter",
     csv({.delimiter = ".", .quote = '\'', .escape = '\'', .null_str = "\\N"}),
     all(VarFormat::CopyCsv),
     {.delimited = true, .after = "\n"}},
    {"csv two byte delimiter",
     csv({.delimiter = "||"}),
     all(VarFormat::CopyCsv),
     {.tag = 'd', .delimited = true, .after = "\n"}},
    {"csv four byte delimiter",
     csv({.delimiter = "-1;."}),
     all(VarFormat::CopyCsv),
     {.delimited = true, .after = "\n"}},
    {"csv force quote",
     csv({}),
     [](size_t column) {
       return column % 2 == 0 ? VarFormat::CopyCsvQuoted : VarFormat::CopyCsv;
     },
     {.delimited = true, .after = "\n"}},
    {"csv without quote",
     csv({.delimiter = "\t", .quote = '\0', .escape = '\0'}),
     all(VarFormat::CopyCsv),
     {.delimited = true, .after = "\n"}},
  };
}

void FillRandom(duckdb::DataChunk& chunk,
                std::span<const duckdb::LogicalType> types, uint64_t seed) {
  std::mt19937_64 rng{seed};
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(),
                   std::vector<duckdb::LogicalType>{types.begin(), types.end()},
                   kRows);
  for (size_t column = 0; column < types.size(); ++column) {
    for (duckdb::idx_t row = 0; row < kRows; ++row) {
      chunk.data[column].SetValue(row, RandomValue(types[column], rng));
    }
    if (types[column] == duckdb::LogicalType::VARCHAR) {
      chunk.data[column].SetValue(
        kLongStringRow, duckdb::Value{std::string(70'000, 'x') + "\t\"\\,|."});
    }
    if (types[column] == duckdb::LogicalType::BLOB) {
      chunk.data[column].SetValue(
        kLongBlobRow, duckdb::Value::BLOB_RAW(std::string(40'000, '\\')));
    }
  }
  chunk.SetCardinalityUnsafe(kRows);
}

bool AllBinary(const Mode& mode, size_t columns) {
  for (size_t column = 0; column < columns; ++column) {
    if (mode.format(column) != VarFormat::Binary) {
      return false;
    }
  }
  return true;
}

void Compare(const Mode& mode, std::span<const duckdb::LogicalType> types,
             const duckdb::DataChunk& chunk, const Expectations& texts,
             duckdb::idx_t begin, duckdb::idx_t end) {
  std::vector<VarFormat> formats;
  for (size_t column = 0; column < types.size(); ++column) {
    formats.push_back(mode.format(column));
  }
  auto reference_ctx = Context();
  mode.setup(reference_ctx);
  auto chunk_ctx = Context();
  mode.setup(chunk_ctx);
  const auto expected =
    Reference(reference_ctx, types, formats, chunk,
              mode.berlin ? texts.berlin : texts.utc, mode.shape, begin, end);
  const auto actual =
    ByChunk(chunk_ctx, types, formats, chunk, mode.shape, begin, end);
  EXPECT_EQ(Difference(expected, actual), "")
    << mode.name << ", rows [" << begin << ", " << end << ")";
}

TEST(PgSerializeChunkTest, MatchesBinaryReferenceOnFlatVectors) {
  const auto types = Types();
  for (uint64_t seed = 1; seed <= 3; ++seed) {
    duckdb::DataChunk chunk;
    FillRandom(chunk, types, seed);
    for (const auto& mode : Modes()) {
      if (!AllBinary(mode, types.size())) {
        continue;
      }
      Compare(mode, types, chunk, {}, 0, kRows);
      Compare(mode, types, chunk, {}, 3, kRows - 2);
      Compare(mode, types, chunk, {}, kLongStringRow, kLongStringRow + 1);
    }
  }
}

TEST(PgSerializeChunkTest, MatchesBinaryReferenceOnDictionaryAndConstants) {
  const auto types = Types();
  duckdb::DataChunk chunk;
  FillRandom(chunk, types, 7);
  duckdb::SelectionVector sel{kRows};
  for (duckdb::idx_t row = 0; row < kRows; ++row) {
    sel.set_index(row, (row * 7) % kRows);
  }
  chunk.Slice(sel, kRows);
  std::mt19937_64 rng{11};
  for (size_t column = 0; column < types.size(); column += 3) {
    chunk.data[column].Reference(RandomValue(types[column], rng),
                                 duckdb::count_t{kRows});
  }
  for (const auto& mode : Modes()) {
    if (AllBinary(mode, types.size())) {
      Compare(mode, types, chunk, {}, 0, kRows);
    }
  }
}

TEST(PgSerializeChunkTest, MatchesPostgresOnFlatVectors) {
  for (uint64_t seed = 1; seed <= 3; ++seed) {
    Table table;
    FillCases(table, seed);
    const auto texts = TextsOf(table);
    for (const auto& mode : Modes()) {
      Compare(mode, table.types, table.chunk, texts, 0, kRows);
      Compare(mode, table.types, table.chunk, texts, 3, kRows - 2);
      Compare(mode, table.types, table.chunk, texts, kLongStringRow,
              kLongStringRow + 1);
    }
  }
}

TEST(PgSerializeChunkTest, MatchesPostgresOnDictionaryAndConstants) {
  Table table;
  FillCases(table, 7);
  duckdb::SelectionVector sel{kRows};
  for (duckdb::idx_t row = 0; row < kRows; ++row) {
    sel.set_index(row, (row * 7) % kRows);
  }
  table.chunk.Slice(sel, kRows);
  for (auto& picks : table.picks) {
    std::vector<size_t> sliced(kRows);
    for (duckdb::idx_t row = 0; row < kRows; ++row) {
      sliced[row] = picks[sel.get_index(row)];
    }
    picks = std::move(sliced);
  }
  std::mt19937_64 rng{11};
  for (size_t column = 0; column < table.types.size(); column += 3) {
    const auto pick = rng() % table.regular[column];
    table.chunk.data[column].Reference(table.cases[column][pick].value,
                                       duckdb::count_t{kRows});
    std::ranges::fill(table.picks[column], pick);
  }
  const auto texts = TextsOf(table);
  for (const auto& mode : Modes()) {
    Compare(mode, table.types, table.chunk, texts, 0, kRows);
  }
}

TEST(PgSerializeChunkTest, MatchesPostgresForSingleColumnCsv) {
  const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::VARCHAR};
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), {types[0]}, kRows);
  Texts texts(1);
  for (duckdb::idx_t row = 0; row < kRows; ++row) {
    const auto string = kStrings[row % std::size(kStrings)];
    chunk.data[0].SetValue(row, row % 5 == 0
                                  ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                                  : duckdb::Value{std::string{string}});
    texts[0].push_back(row % 5 == 0 ? std::nullopt
                                    : std::optional<std::string_view>{string});
  }
  chunk.SetCardinalityUnsafe(kRows);
  const Mode mode{
    "csv single column",
    [](irs::pg::SerializationContext& ctx) {
      irs::pg::SetCopyCsv(ctx, {.single_column = true});
    },
    [](size_t) { return VarFormat::CopyCsv; },
    {.delimited = true, .after = "\n"},
  };
  Compare(mode, types, chunk, {texts, texts}, 0, kRows);
}

TEST(PgSerializeChunkTest, ArraysCarryTheGivenElementOid) {
  const std::vector<duckdb::LogicalType> types{
    duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
    duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
    duckdb::LogicalType::LIST(
      duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR))};
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
  chunk.data[0].SetValue(0, duckdb::Value::LIST({duckdb::Value("a")}));
  chunk.data[1].SetValue(0,
                         duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, {}));
  chunk.data[2].SetValue(
    0, duckdb::Value::LIST({duckdb::Value::LIST({duckdb::Value("b")})}));
  chunk.SetCardinalityUnsafe(1);
  const std::vector<VarFormat> formats(types.size(), VarFormat::Binary);
  const std::vector<irs::pg::RemoteType> remote{
    {.oid = 1015, .children = {{.oid = 1043}}},
    {.oid = 1014, .children = {{.oid = 1042}}},
    {.oid = 1015, .children = {{.children = {{.oid = 1043}}}}}};
  auto ctx = Context();
  sdb::message::Buffer out{64, 4096};
  irs::pg::ChunkSerializer serializer{types, formats, ctx, remote};
  serializer.Write(out, ctx, chunk, 0, 1, {.field_count = true});
  const auto bytes = Collect(out);
  const auto element_oid = [&](size_t at) {
    return absl::big_endian::Load32(bytes.data() + at);
  };
  constexpr size_t kFirst = 2;
  constexpr size_t kEmpty = kFirst + 4 + 20 + 4 + 1;
  constexpr size_t kNested = kEmpty + 4 + 12;
  ASSERT_GE(bytes.size(), kNested + 4 + 12);
  EXPECT_EQ(element_oid(kFirst + 4 + 8), 1043U);
  EXPECT_EQ(element_oid(kEmpty + 4 + 8), 1042U);
  EXPECT_EQ(element_oid(kNested + 4 + 8), 1043U);
}

TEST(PgSerializeChunkTest, RecordsCarryTheGivenFieldOids) {
  const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::STRUCT(
    {{"t", duckdb::LogicalType::VARCHAR},
     {"v", duckdb::LogicalType::VARCHAR},
     {"a", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)}})};
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
  chunk.data[0].SetValue(
    0,
    duckdb::Value::STRUCT({{"t", duckdb::Value("x")},
                           {"v", duckdb::Value("y")},
                           {"a", duckdb::Value::LIST({duckdb::Value("z")})}}));
  chunk.SetCardinalityUnsafe(1);
  const std::vector<VarFormat> formats(types.size(), VarFormat::Binary);
  const std::vector<irs::pg::RemoteType> remote{
    {.oid = 16400,
     .children = {{.oid = 25},
                  {.oid = 1043},
                  {.oid = 1015, .children = {{.oid = 1043}}}}}};
  auto ctx = Context();
  sdb::message::Buffer out{64, 4096};
  irs::pg::ChunkSerializer serializer{types, formats, ctx, remote};
  serializer.Write(out, ctx, chunk, 0, 1, {.field_count = true});
  const auto bytes = Collect(out);
  const auto oid = [&](size_t at) {
    return absl::big_endian::Load32(bytes.data() + at);
  };
  constexpr size_t kFirstField = 2 + 4 + 4;
  constexpr size_t kSecondField = kFirstField + 4 + 4 + 1;
  constexpr size_t kThirdField = kSecondField + 4 + 4 + 1;
  ASSERT_GE(bytes.size(), kThirdField + 4 + 4 + 12);
  EXPECT_EQ(oid(kFirstField), 25U);
  EXPECT_EQ(oid(kSecondField), 1043U);
  EXPECT_EQ(oid(kThirdField), 1015U);
  EXPECT_EQ(oid(kThirdField + 4 + 4 + 8), 1043U);
}

TEST(PgSerializeChunkTest, WritesRowsWithoutColumns) {
  duckdb::DataChunk chunk;
  chunk.SetCardinalityUnsafe(4);
  auto ctx = Context();
  sdb::message::Buffer out{64, 4096};
  irs::pg::ChunkSerializer serializer{{}, {}, ctx};
  serializer.Write(out, ctx, chunk, 0, 4, {.tag = 'D', .field_count = true});
  EXPECT_EQ(Collect(out),
            std::string(std::string_view{
              "D\0\0\0\6\0\0D\0\0\0\6\0\0D\0\0\0\6\0\0D\0\0\0\6\0\0", 28}));
}

}  // namespace
