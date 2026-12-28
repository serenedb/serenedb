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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <functional>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/codecs/numeric/alp_primitives.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/index_dir.hpp"

namespace tests::codecs {

using enum duckdb::CompressionType;
using duckdb::LogicalType;
using duckdb::Value;

inline constexpr irs::field_id kField = 3;
inline constexpr std::string_view kSeg = "seg";
inline constexpr uint32_t kRgSize = 4096;
inline constexpr uint64_t kRows = 3 * kRgSize + 517;

struct Case {
  std::string name;
  LogicalType type;
  duckdb::CompressionType codec;
  std::function<bool(uint64_t)> valid;
  std::function<Value(uint64_t)> value;
  bool stored = true;
  irs::WriteTier tier = irs::WriteTier::Flush;
  uint64_t rows = kRows;
  uint32_t rg_size = kRgSize;
};

inline uint64_t Mix(uint64_t g) noexcept {
  g += 0x9E3779B97F4A7C15ULL;
  g = (g ^ (g >> 30)) * 0xBF58476D1CE4E5B9ULL;
  g = (g ^ (g >> 27)) * 0x94D049BB133111EBULL;
  return g ^ (g >> 31);
}

inline bool All(uint64_t) { return true; }
inline bool Periodic(uint64_t g) { return g % 17 != 0; }
inline bool NullRuns(uint64_t g) { return (g / 300) % 5 != 0; }
inline bool Rare(uint64_t g) { return g % 50 == 0; }
inline bool FirstRowsNull(uint64_t g) { return g % kRgSize >= 700; }

inline Value Int(const LogicalType& type, int64_t v) {
  return Value::BIGINT(v).DefaultCastAs(type);
}

inline Value NearMaximum(const LogicalType& type, uint64_t below) {
  const auto top = Value::MaximumValue(type)
                     .DefaultCastAs(LogicalType::HUGEINT)
                     .GetValue<duckdb::hugeint_t>();
  return Value::HUGEINT(top - duckdb::hugeint_t{static_cast<int64_t>(below)})
    .DefaultCastAs(type);
}

inline Value Wide(const LogicalType& type, uint64_t g) {
  const auto m = Mix(g);
  switch (type.id()) {
    case duckdb::LogicalTypeId::TINYINT:
      return Value::TINYINT(static_cast<int8_t>(m));
    case duckdb::LogicalTypeId::UTINYINT:
      return Value::UTINYINT(static_cast<uint8_t>(m));
    case duckdb::LogicalTypeId::SMALLINT:
      return Value::SMALLINT(static_cast<int16_t>(m));
    case duckdb::LogicalTypeId::USMALLINT:
      return Value::USMALLINT(static_cast<uint16_t>(m));
    case duckdb::LogicalTypeId::INTEGER:
      return Value::INTEGER(static_cast<int32_t>(m));
    case duckdb::LogicalTypeId::UINTEGER:
      return Value::UINTEGER(static_cast<uint32_t>(m));
    case duckdb::LogicalTypeId::BIGINT:
      return Value::BIGINT(static_cast<int64_t>(m));
    case duckdb::LogicalTypeId::UBIGINT:
      return Value::UBIGINT(m);
    case duckdb::LogicalTypeId::HUGEINT:
      return Value::HUGEINT(
        duckdb::hugeint_t{static_cast<int64_t>(m), Mix(g + 1)});
    default:
      return Value::UHUGEINT(duckdb::uhugeint_t{m, Mix(g + 1)});
  }
}

using CheckCase = std::function<void(const Case&)>;

inline std::vector<Value> ExpectedRows(const Case& c) {
  std::vector<Value> rows;
  rows.reserve(c.rows);
  for (uint64_t g = 0; g < c.rows; ++g) {
    rows.push_back(c.valid(g) ? c.value(g) : Value{c.type});
  }
  return rows;
}

inline void WriteCase(const tests::IndexDir& dir, const Case& c,
                      const std::vector<Value>& rows) {
  irs::ColWriter w{dir.Tracker(kSeg), c.tier};
  auto& cw = w.OpenColumn(
    kField, c.type, {.row_group_size = c.rg_size, .compression = c.codec});
  for (uint64_t pos = 0; pos < c.rows;) {
    const auto take =
      std::min<duckdb::idx_t>(c.rows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector v{c.type, STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t k = 0; k < take; ++k) {
      v.SetValue(k, rows[pos + k]);
    }
    duckdb::FlatVector::SetSize(v, take);
    cw.Append(v, take);
    pos += take;
  }
  ASSERT_TRUE(w.Commit(0));
  dir.Seal(kSeg, *w.TakeReader());
}

inline const std::vector<LogicalType>& IntegerTypes() {
  static const std::vector<LogicalType> kTypes{
    LogicalType::TINYINT,   LogicalType::UTINYINT, LogicalType::SMALLINT,
    LogicalType::USMALLINT, LogicalType::INTEGER,  LogicalType::UINTEGER,
    LogicalType::BIGINT,    LogicalType::UBIGINT,  LogicalType::HUGEINT,
    LogicalType::UHUGEINT,
  };
  return kTypes;
}

inline bool AtLeast16Bits(const LogicalType& type) {
  return duckdb::GetTypeIdSize(type.InternalType()) >= sizeof(int16_t);
}

inline void BitpackingCases(const CheckCase& check) {
  for (const auto& type : IntegerTypes()) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(type.ToString(), " ", shape);
    };
    check({name("for"), type, COMPRESSION_BITPACKING, Periodic,
           [&](uint64_t g) { return Int(type, (g * 7919) % 100); }});
    check({name("constant groups"), type, COMPRESSION_BITPACKING, All,
           [&](uint64_t g) { return Int(type, (g / 5000) % 3); }});
    check({name("constant groups with nulls"), type, COMPRESSION_BITPACKING,
           NullRuns,
           [&](uint64_t g) { return Int(type, 7 + (g / 3000) % 2); }});
    check({name("mostly null"), type, COMPRESSION_BITPACKING, Rare,
           [&](uint64_t g) { return Int(type, g % 77); }});
    check({name("wide"), type, COMPRESSION_BITPACKING, Periodic,
           [&](uint64_t g) { return Wide(type, g); }, /*stored=*/false});
    const auto size = duckdb::GetTypeIdSize(type.InternalType());
    if (size <= sizeof(int64_t)) {
      check({name("near the maximum"), type, COMPRESSION_BITPACKING, Periodic,
             [&](uint64_t g) { return NearMaximum(type, Mix(g) % 28); }});
      check({name("near the maximum without nulls"), type,
             COMPRESSION_BITPACKING, All,
             [&](uint64_t g) { return NearMaximum(type, Mix(g) % 28); }});
      if (type.IsUnsigned()) {
        check({name("the whole range"), type, COMPRESSION_BITPACKING, All,
               [&](uint64_t g) { return Wide(type, g); }});
      }
    }
    if (!AtLeast16Bits(type)) {
      check({name("steps"), type, COMPRESSION_BITPACKING, All,
             [&](uint64_t g) { return Int(type, 3 + (g % 2048) % 40 * 3); },
             /*stored=*/false});
      check({name("small steps with noise"), type, COMPRESSION_BITPACKING, All,
             [&](uint64_t g) {
               return Int(type, (g % 2048) % 50 * 2 + (g * 7919) % 2);
             },
             /*stored=*/false});
      constexpr uint64_t kShortGroup = 100;
      check({name("a short last group counting up"), type,
             COMPRESSION_BITPACKING, All,
             [&](uint64_t g) {
               return Int(type, g < kRgSize ? (g * 7919) % 100 : g - kRgSize);
             },
             /*stored=*/true, irs::WriteTier::Flush, kRgSize + kShortGroup});
      check({name("a short last group with uneven steps"), type,
             COMPRESSION_BITPACKING, All,
             [&](uint64_t g) {
               return Int(type, g < kRgSize ? (g * 7919) % 100
                                            : g - kRgSize + (g * 7919) % 2);
             },
             /*stored=*/true, irs::WriteTier::Flush, kRgSize + kShortGroup});
      continue;
    }
    if (!type.IsUnsigned() && size <= sizeof(int64_t)) {
      const int64_t step = size == sizeof(int16_t)   ? 31
                           : size == sizeof(int32_t) ? 2'090'000
                                                     : 9'000'000'000'000'000;
      const auto lowest = Value::MinimumValue(type).GetValue<int64_t>() + 1;
      check({name("a sawtooth across the range"), type, COMPRESSION_BITPACKING,
             All, [&, step, lowest](uint64_t g) {
               return Int(
                 type, static_cast<int64_t>(
                         static_cast<uint64_t>(lowest) +
                         g % 2048 * static_cast<uint64_t>(step) + Mix(g) % 2));
             }});
    }
    if (type.id() == duckdb::LogicalTypeId::BIGINT) {
      constexpr int64_t kLow = -4'700'000'000'000'000'000;
      constexpr int64_t kJump = std::numeric_limits<int64_t>::max() - 1000;
      check({name("one step as wide as the type"), type, COMPRESSION_BITPACKING,
             All, [&](uint64_t g) {
               const auto p = static_cast<int64_t>(g % 2048);
               return Int(type, kLow + p + (p < 1024 ? 0 : kJump - 1));
             }});
      const auto lowest = Value::MinimumValue(type).GetValue<int64_t>();
      const auto highest = Value::MaximumValue(type).GetValue<int64_t>();
      check({name("falling to the minimum"), type, COMPRESSION_BITPACKING, All,
             [&, lowest](uint64_t g) {
               return Int(type, lowest + 82000 -
                                  static_cast<int64_t>(g % 2048) * 40 +
                                  static_cast<int64_t>(Mix(g) % 4));
             }});
      check({name("rising to the maximum"), type, COMPRESSION_BITPACKING, All,
             [&, highest](uint64_t g) {
               return Int(type, highest - 82000 +
                                  static_cast<int64_t>(g % 2048) * 40 -
                                  static_cast<int64_t>(Mix(g) % 4));
             }});
    }
    check({name("constant delta"), type, COMPRESSION_BITPACKING, All,
           [&](uint64_t g) { return Int(type, 11 + (g % 2048) * 3); }});
    check({name("falling constant delta"), type, COMPRESSION_BITPACKING, All,
           [&](uint64_t g) { return Int(type, 9000 - (g % 2048) * 4); }});
    check(
      {name("delta for"), type, COMPRESSION_BITPACKING, All,
       [&](uint64_t g) { return Int(type, (g % 2048) * 3 + (g * 7919) % 5); }});
    check({name("delta for with nulls"), type, COMPRESSION_BITPACKING, Periodic,
           [&](uint64_t g) {
             return Int(type, 20000 - (g % 2048) * 7 - (g * 31) % 3);
           }});
  }
}

inline void RleCases(const CheckCase& check) {
  auto types = IntegerTypes();
  types.push_back(LogicalType::FLOAT);
  types.push_back(LogicalType::DOUBLE);
  types.push_back(LogicalType::BOOLEAN);
  for (const auto& type : types) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(type.ToString(), " ", shape);
    };
    const auto item = [&](int64_t v) {
      return type.id() == duckdb::LogicalTypeId::BOOLEAN
               ? Value::BOOLEAN(v % 2 == 0)
               : Int(type, v);
    };
    check({name("runs"), type, COMPRESSION_RLE, All,
           [&](uint64_t g) { return item((g / 37) % 11); }});
    check({name("runs with nulls"), type, COMPRESSION_RLE, Periodic,
           [&](uint64_t g) { return item((g / 13) % 100); }});
    check({name("long runs with null runs"), type, COMPRESSION_RLE, NullRuns,
           [&](uint64_t g) { return item(g / 3000); }});
    check({name("runs longer than a vector"), type, COMPRESSION_RLE, All,
           [&](uint64_t g) { return item(g / 5000); }});
    check(
      {name("runs that turn single"), type, COMPRESSION_RLE, All,
       [&](uint64_t g) { return item(g % kRgSize < 3000 ? g / 500 : g % 90); },
       /*stored=*/false});
  }
}

inline void WideIntegerCases(const CheckCase& check) {
  for (const LogicalType type : {LogicalType::HUGEINT, LogicalType::UHUGEINT}) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(type.ToString(), " ", shape);
    };
    const auto halves = [&](uint64_t k) {
      return Value::HUGEINT(duckdb::hugeint_t{static_cast<int64_t>(k), Mix(k)})
        .DefaultCastAs(type);
    };
    const auto narrow = [&](uint64_t g) {
      return Int(type, static_cast<int64_t>((g / 1024) % 4 * 25 + Mix(g) % 16));
    };
    check({name("narrow"), type, COMPRESSION_BITPACKING, All, narrow});
    check({name("narrow with nulls"), type, COMPRESSION_BITPACKING, Periodic,
           narrow});
    check({name("steps"), type, COMPRESSION_COL_DELTA, All,
           [&](uint64_t g) { return Int(type, static_cast<int64_t>(g / 3)); }});
    check({name("runs"), type, COMPRESSION_RLE, All, [&](uint64_t g) {
             return Int(type, static_cast<int64_t>((g / 37) % 11));
           }});
    check({name("runs with nulls"), type, COMPRESSION_RLE, Periodic,
           [&](uint64_t g) {
             return Int(type, static_cast<int64_t>((g / 13) % 100));
           }});
    check(
      {name("runs longer than a vector"), type, COMPRESSION_RLE, All,
       [&](uint64_t g) { return Int(type, static_cast<int64_t>(g / 5000)); }});
    check(
      {name("few values"), type, COMPRESSION_COL_DICT, All, [&](uint64_t g) {
         return Int(type, static_cast<int64_t>(Mix(g) % 40 * 1000003));
       }});
    check({name("runs in two halves"), type, COMPRESSION_RLE, All,
           [&](uint64_t g) { return halves((g / 37) % 11); }});
    check({name("long runs in two halves"), type, COMPRESSION_RLE, All,
           [&](uint64_t g) { return halves(g / 5000); }});
    check({name("few values in two halves"), type, COMPRESSION_COL_DICT, All,
           [&](uint64_t g) { return halves(Mix(g) % 40); }});
  }
}

inline void NumericCases(const CheckCase& check) {
  const LogicalType types[] = {
    LogicalType::TINYINT,   LogicalType::UTINYINT, LogicalType::SMALLINT,
    LogicalType::USMALLINT, LogicalType::INTEGER,  LogicalType::UINTEGER,
    LogicalType::BIGINT,    LogicalType::UBIGINT,  LogicalType::FLOAT,
    LogicalType::DOUBLE,
  };
  using Gen = std::function<Value(uint64_t)>;
  for (const auto& type : types) {
    const bool real = type.id() == duckdb::LogicalTypeId::FLOAT ||
                      type.id() == duckdb::LogicalTypeId::DOUBLE;
    const auto item = [&](int64_t v) {
      return real
               ? Value::DOUBLE(static_cast<double>(v) / 4).DefaultCastAs(type)
               : Int(type, v);
    };
    const auto wide = [&](uint64_t k) {
      return real ? Value::DOUBLE(static_cast<double>(Mix(k) % 1000003) / 7)
                      .DefaultCastAs(type)
                  : Wide(type, k);
    };
    const auto numeric = [&](duckdb::CompressionType codec,
                             std::string_view shape, const Gen& value,
                             bool (*valid)(uint64_t) = All) {
      check({absl::StrCat(type.ToString(), " ",
                          duckdb::CompressionTypeToString(codec), " ", shape),
             type, codec, valid, value});
    };
    const auto bits = [&](uint64_t offset) {
      return type.id() == duckdb::LogicalTypeId::FLOAT
               ? Value::FLOAT(std::bit_cast<float>(
                   static_cast<uint32_t>(0x3f800000 + offset)))
               : Value::DOUBLE(
                   std::bit_cast<double>(0x3ff0000000000000ULL + offset));
    };
    const Gen narrow = [&](uint64_t g) {
      return real
               ? bits(Mix(g) % 200)
               : item(static_cast<int64_t>((g / 1024) % 4 * 25 + Mix(g) % 16));
    };
    const Gen spread = [&](uint64_t g) { return wide(g); };
    for (const auto codec :
         {COMPRESSION_BITPACKING, COMPRESSION_LZ4, COMPRESSION_ZSTD}) {
      numeric(codec, "narrow", narrow);
      numeric(codec, "spread", spread);
      numeric(codec, "narrow with nulls", narrow, Periodic);
    }
    if (real) {
      const uint64_t mid = type.id() == duckdb::LogicalTypeId::FLOAT
                             ? 40000
                             : uint64_t{4000000000};
      numeric(COMPRESSION_BITPACKING, "close bit patterns",
              [&](uint64_t g) { return bits(Mix(g) % mid); });
    }
    const Gen steps = [&](uint64_t g) {
      return item(static_cast<int64_t>(g / 1000));
    };
    const Gen noisy = [&](uint64_t g) {
      return item(static_cast<int64_t>((g / 100 + Mix(g) % 3) % 100));
    };
    for (const auto codec : {COMPRESSION_COL_DELTA, COMPRESSION_COL_DELTA_LZ4,
                             COMPRESSION_COL_DELTA_ZSTD}) {
      numeric(codec, "steps", steps);
      numeric(codec, "noisy steps", noisy);
      numeric(codec, "steps with nulls", steps, Periodic);
    }
    const Gen runs = [&](uint64_t g) {
      return item(static_cast<int64_t>((g / 37) % 11));
    };
    for (const auto codec :
         {COMPRESSION_RLE, COMPRESSION_COL_RLE_LZ4, COMPRESSION_COL_RLE_ZSTD}) {
      numeric(codec, "runs", runs);
      numeric(codec, "runs with null runs", runs, NullRuns);
    }
    check({absl::StrCat(type.ToString(), " RLE_LZ4 a run of 70000 rows"), type,
           COMPRESSION_COL_RLE_LZ4, All,
           [&](uint64_t g) { return item(g < 70000 ? 3 : 5); },
           /*stored=*/true, irs::WriteTier::Flush, /*rows=*/140000,
           /*rg_size=*/131072});
    if (duckdb::GetTypeIdSize(type.InternalType()) == 1) {
      continue;
    }
    const Gen fifty = [&](uint64_t g) { return wide(Mix(g) % 50); };
    const Gen two_hundred = [&](uint64_t g) { return wide(Mix(g) % 200); };
    const Gen three_hundred = [&](uint64_t g) { return wide(Mix(g) % 300); };
    for (const auto codec :
         {COMPRESSION_COL_DICT, COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD}) {
      numeric(codec, "50 values", fifty);
      numeric(codec, "200 values", two_hundred);
      numeric(codec, "300 values", three_hundred);
      numeric(codec, "50 values with nulls", fifty, Periodic);
    }
  }
}

inline void LongRunCases(const CheckCase& check) {
  for (const LogicalType type : {LogicalType::BIGINT, LogicalType::DOUBLE}) {
    check({absl::StrCat(type.ToString(), " one long run"), type,
           COMPRESSION_RLE, All,
           [&](uint64_t g) {
             return Int(type, g < 70000 ? 3 : static_cast<int64_t>(g / 2 % 50));
           },
           /*stored=*/true, irs::WriteTier::Flush,
           /*rows=*/140000,
           /*rg_size=*/131072});
  }
}

inline void UncompressedAndConstantCases(const CheckCase& check) {
  auto types = IntegerTypes();
  types.push_back(LogicalType::FLOAT);
  types.push_back(LogicalType::DOUBLE);
  types.push_back(LogicalType::BOOLEAN);
  for (const auto& type : types) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(type.ToString(), " ", shape);
    };
    const auto item = [&](int64_t v) {
      return type.id() == duckdb::LogicalTypeId::BOOLEAN
               ? Value::BOOLEAN(v % 3 == 0)
               : Int(type, v);
    };
    for (const auto& valid : {std::function<bool(uint64_t)>{All},
                              std::function<bool(uint64_t)>{Periodic},
                              std::function<bool(uint64_t)>{NullRuns},
                              std::function<bool(uint64_t)>{FirstRowsNull}}) {
      check({name("uncompressed"), type, COMPRESSION_UNCOMPRESSED, valid,
             [&](uint64_t g) { return item((g * 7919) % 120); }});
      check({name("constant"), type, COMPRESSION_AUTO, valid,
             [&](uint64_t) { return item(42); }});
    }
    check({name("all null"), type, COMPRESSION_AUTO,
           [](uint64_t) { return false; }, [&](uint64_t) { return item(1); }});
  }
  check({"interval uncompressed", LogicalType::INTERVAL,
         COMPRESSION_UNCOMPRESSED, Periodic, [](uint64_t g) {
           return Value::INTERVAL(static_cast<int32_t>(g % 12),
                                  static_cast<int32_t>(g % 28),
                                  static_cast<int64_t>(g) * 1000);
         }});
  check({"interval constant", LogicalType::INTERVAL, COMPRESSION_AUTO, All,
         [](uint64_t) { return Value::INTERVAL(1, 2, 3); }});
}

inline void AlpCases(const CheckCase& check) {
  for (const auto& type :
       std::vector<LogicalType>{LogicalType::FLOAT, LogicalType::DOUBLE}) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(type.ToString(), " ", shape);
    };
    const auto item = [&](double v) {
      return type.id() == duckdb::LogicalTypeId::FLOAT
               ? Value::FLOAT(static_cast<float>(v))
               : Value::DOUBLE(v);
    };
    for (const auto& valid : {std::function<bool(uint64_t)>{All},
                              std::function<bool(uint64_t)>{Periodic},
                              std::function<bool(uint64_t)>{NullRuns}}) {
      check(
        {name("alp decimals"), type, COMPRESSION_ALP, valid, [&](uint64_t g) {
           return item(static_cast<double>(g % 10000) / 100.0);
         }});
      check(
        {name("alp exceptions"), type, COMPRESSION_ALP, valid, [&](uint64_t g) {
           return g % 101 == 0
                    ? item(std::sqrt(static_cast<double>(g)) * 1.000001)
                    : item(static_cast<double>(g % 1000) / 10.0);
         }});
      check({name("alp one value"), type, COMPRESSION_ALP, valid,
             [&](uint64_t g) { return item(g % 4096 < 2048 ? 2.5 : 3.25); },
             /*stored=*/false});
      check({name("alprd"), type, COMPRESSION_ALPRD, valid, [&](uint64_t g) {
               return item(std::sin(static_cast<double>(g)) * 12345.678901234);
             }});
      check({name("alprd exceptions"), type, COMPRESSION_ALPRD, valid,
             [&](uint64_t g) {
               return g % 97 == 0 ? item(-1e30 * static_cast<double>(g + 1))
                                  : item(std::sin(static_cast<double>(g)));
             }});
    }
    if (type.id() == duckdb::LogicalTypeId::DOUBLE) {
      check({name("alprd right parts that span nine bytes"), type,
             COMPRESSION_ALPRD, All, [&](uint64_t g) {
               const auto bits = g * 0x9E3779B97F4A7C15ULL;
               return item(std::bit_cast<double>(
                 (bits & ((uint64_t{1} << 59) - 1)) | bits >> 61 << 60));
             }});
      check({name("alp digits near the limit"), type, COMPRESSION_ALP, All,
             [&](uint64_t g) {
               return item(0x1p63 - 0x1p20 * static_cast<double>(1 + g % 1000));
             }});
      for (const double edge :
           {2147483647.0, 2147483648.0, -2147482625.0, -2147482626.0}) {
        check({name("alp integers on and past the 32-bit limits"), type,
               COMPRESSION_ALP, All, [&, edge](uint64_t g) {
                 return item(edge - static_cast<double>(g % 1024));
               }});
      }
    }
    check({name("alp a value that rounds past the limit"), type,
           COMPRESSION_ALP, All, [&](uint64_t g) {
             return g % 4 == 0 ? item(9223372036854774784.0)
                               : item(static_cast<double>(g % 1000));
           }});
    constexpr uint32_t kSampledRows =
      (irs::codecs::alp::kRowGroupSamplesJump + 1) * STANDARD_VECTOR_SIZE;
    constexpr uint64_t kShortLastVector =
      2 * uint64_t{kSampledRows} - STANDARD_VECTOR_SIZE +
      irs::codecs::alp::kSamplesPerVector - 1;
    check(
      {name("alp short last vector"), type, COMPRESSION_ALP, All,
       [&](uint64_t g) { return item(static_cast<double>(g % 10000) / 100.0); },
       /*stored=*/true, irs::WriteTier::Flush, kShortLastVector, kSampledRows});
    check({name("alprd short last vector"), type, COMPRESSION_ALPRD, All,
           [&](uint64_t g) {
             return item(std::sin(static_cast<double>(g)) * 12345.678901234);
           },
           /*stored=*/true, irs::WriteTier::Flush, kShortLastVector,
           kSampledRows});
  }
}

inline void RoaringCases(const CheckCase& check) {
  struct Bits {
    std::string_view name;
    std::function<bool(uint64_t)> at;
  };
  const auto irregular = [](uint64_t g) { return Mix(g) % 2 == 0; };
  const std::vector<Bits> valid{
    {"all", All},
    {"irregular", irregular},
    {"irregular after whole words",
     [&](uint64_t g) {
       const auto at = g % STANDARD_VECTOR_SIZE;
       return at < 64 || (at >= 640 && at < 704) || irregular(g);
     }},
    {"runs", NullRuns},
    {"short runs", [](uint64_t g) { return g / 50 % 4 != 0; }},
    {"rare", Rare},
    {"few", [](uint64_t g) { return g % 700 != 3; }},
    {"frequent", Periodic},
    {"a kind per vector",
     [&](uint64_t g) {
       switch (g / STANDARD_VECTOR_SIZE % 4) {
         case 0:
           return irregular(g);
         case 1:
           return NullRuns(g);
         case 2:
           return Rare(g);
         default:
           return Periodic(g);
       }
     }},
  };
  const std::vector<Bits> values{
    {"irregular", [&](uint64_t g) { return irregular(g + 1); }},
    {"irregular after whole words",
     [&](uint64_t g) {
       const auto at = g % STANDARD_VECTOR_SIZE;
       return at < 64 || (at >= 640 && at < 704) || irregular(g + 1);
     }},
    {"runs", [](uint64_t g) { return g / 211 % 2 == 0; }},
    {"long runs", [](uint64_t g) { return g / 1500 % 2 == 0; }},
    {"rare", [](uint64_t g) { return g % 61 == 7; }},
    {"few", [](uint64_t g) { return g % 700 == 0; }},
    {"frequent", [](uint64_t g) { return g % 13 != 5; }},
    {"a kind per vector",
     [&](uint64_t g) {
       switch (g / STANDARD_VECTOR_SIZE % 4) {
         case 0:
           return g % 13 != 5;
         case 1:
           return g % 61 == 7;
         case 2:
           return g / 211 % 2 == 0;
         default:
           return irregular(g + 1);
       }
     }},
  };
  for (const auto& rows : valid) {
    for (const auto& bits : values) {
      check({absl::StrCat("valid ", rows.name, ", true ", bits.name),
             LogicalType::BOOLEAN, COMPRESSION_ROARING, rows.at,
             [&](uint64_t g) { return Value::BOOLEAN(bits.at(g)); }});
    }
  }
}

inline void AutoCases(const CheckCase& check) {
  auto types = IntegerTypes();
  types.resize(8);
  types.push_back(LogicalType::FLOAT);
  types.push_back(LogicalType::DOUBLE);
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    for (const auto& type : types) {
      const auto name = [&](std::string_view shape) {
        return absl::StrCat(type.ToString(), " ", shape, " tier ",
                            static_cast<int>(tier));
      };
      const bool real = type.id() == duckdb::LogicalTypeId::FLOAT ||
                        type.id() == duckdb::LogicalTypeId::DOUBLE;
      const auto item = [&](int64_t v) { return Int(type, v); };
      const auto wide = [&](uint64_t g) {
        return real ? Value::DOUBLE(std::sin(static_cast<double>(g)) * 1e6)
                        .DefaultCastAs(type)
                    : Wide(type, g);
      };
      check({name("narrow"), type, COMPRESSION_AUTO, Periodic,
             [&](uint64_t g) { return item((g * 7919) % 100); },
             /*stored=*/false, tier});
      check({name("runs"), type, COMPRESSION_AUTO, NullRuns,
             [&](uint64_t g) { return item((g / 37) % 11); },
             /*stored=*/false, tier});
      check({name("few wide values"), type, COMPRESSION_AUTO, All,
             [&](uint64_t g) { return wide(g % 13); }, /*stored=*/false, tier});
      check({name("runs of wide values"), type, COMPRESSION_AUTO, Periodic,
             [&](uint64_t g) { return wide((g / 50) % 7); }, /*stored=*/false,
             tier});
      check({name("wide"), type, COMPRESSION_AUTO, All,
             [&](uint64_t g) { return wide(g); }, /*stored=*/false, tier});
      check({name("mostly null"), type, COMPRESSION_AUTO, Rare,
             [&](uint64_t g) { return item(g % 77); }, /*stored=*/false, tier});
      if (AtLeast16Bits(type)) {
        check({name("sorted"), type, COMPRESSION_AUTO, All,
               [&](uint64_t g) {
                 return item(static_cast<int64_t>(g) + (g * 7919) % 2);
               },
               /*stored=*/false, tier});
      }
    }
  }
}

inline void AutoWideIntegerCases(const CheckCase& check) {
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    for (const LogicalType type :
         {LogicalType::HUGEINT, LogicalType::UHUGEINT}) {
      const auto name = [&](std::string_view shape) {
        return absl::StrCat(type.ToString(), " ", shape, " tier ",
                            static_cast<int>(tier));
      };
      const auto item = [&](int64_t v) { return Int(type, v); };
      check({name("narrow"), type, COMPRESSION_AUTO, Periodic,
             [&](uint64_t g) { return item((g * 7919) % 100); },
             /*stored=*/false, tier});
      check({name("runs"), type, COMPRESSION_AUTO, NullRuns,
             [&](uint64_t g) { return item((g / 37) % 11); },
             /*stored=*/false, tier});
      check({name("steps"), type, COMPRESSION_AUTO, All,
             [&](uint64_t g) { return item(11 + (g % 2048) * 3); },
             /*stored=*/false, tier});
      check({name("sorted"), type, COMPRESSION_AUTO, All,
             [&](uint64_t g) {
               return item(static_cast<int64_t>(g) * 5 + (g * 7919) % 3);
             },
             /*stored=*/false, tier});
      check({name("wide"), type, COMPRESSION_AUTO, Periodic,
             [&](uint64_t g) { return Wide(type, g); }, /*stored=*/false,
             tier});
    }
  }
}

inline void TextCases(const CheckCase& check) {
  static constexpr duckdb::CompressionType kCodecs[] = {
    COMPRESSION_DICT_LZ4,           COMPRESSION_LZ4,
    COMPRESSION_DICT_ZSTD,          COMPRESSION_ZSTD,
    COMPRESSION_DICT_FSST,          COMPRESSION_FSST,
    COMPRESSION_COL_DICT_FSST_PLUS, COMPRESSION_COL_FSST_PLUS,
    COMPRESSION_COL_DICT_ONPAIR,    COMPRESSION_COL_ONPAIR,
    COMPRESSION_COL_DICT_FSST12,    COMPRESSION_COL_FSST12,
  };
  const std::string filler(400, 'w');
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    for (const auto codec : kCodecs) {
      const auto name = [&](std::string_view shape) {
        return absl::StrCat(duckdb::CompressionTypeToString(codec), " ", shape,
                            " tier ", static_cast<int>(tier));
      };
      check(
        {name("categories"), LogicalType::VARCHAR, codec, Periodic,
         [](uint64_t g) { return Value{absl::StrCat("category_", g % 50)}; },
         /*stored=*/true, tier});
      check({name("unique"), LogicalType::VARCHAR, codec, All,
             [](uint64_t g) {
               return Value{absl::StrCat("https://example.org/items/", g * 7919,
                                         "/detail")};
             },
             /*stored=*/true, tier});
      check({name("long and empty"), LogicalType::VARCHAR, codec, NullRuns,
             [&](uint64_t g) {
               return g % 5 == 0 ? Value{""}
                                 : Value{absl::StrCat(g % 211, "-", filler,
                                                      Mix(g % 300))};
             },
             /*stored=*/true, tier});
      check({name("mostly null"), LogicalType::VARCHAR, codec, Rare,
             [](uint64_t g) { return Value{absl::StrCat("v", g % 9)}; },
             /*stored=*/true, tier});
      check({name("all null"), LogicalType::VARCHAR, codec,
             [](uint64_t) { return false; },
             [](uint64_t) { return Value{"never stored"}; },
             /*stored=*/false, tier});
      check({name("many values in no order"), LogicalType::VARCHAR, codec, All,
             [&](uint64_t g) {
               return Value{
                 absl::StrCat("https://example.org/", Mix(Mix(g) % 3000), "/",
                              std::string_view{filler}.substr(0, 40))};
             },
             /*stored=*/true, tier});
    }
  }
  constexpr uint32_t kLargeDictionary =
    irs::codecs::text::kLazyFilterEntries + 907;
  constexpr uint32_t kLargeGroup = 8 * STANDARD_VECTOR_SIZE;
  for (const auto codec :
       {COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD, COMPRESSION_DICT_FSST,
        COMPRESSION_COL_DICT_FSST_PLUS, COMPRESSION_COL_DICT_ONPAIR,
        COMPRESSION_COL_DICT_FSST12}) {
    check({absl::StrCat(duckdb::CompressionTypeToString(codec),
                        " half of a large dictionary filtered row by row"),
           LogicalType::VARCHAR, codec, All,
           [](uint64_t g) {
             return Value{absl::StrCat("entry_", g % kLargeDictionary)};
           },
           /*stored=*/true, irs::WriteTier::Flush, 2 * kLargeGroup + 517,
           kLargeGroup});
  }
  for (const auto codec : {COMPRESSION_FSST, COMPRESSION_COL_FSST12}) {
    check({absl::StrCat(duckdb::CompressionTypeToString(codec),
                        " frames of mostly empty strings longer than a vector"),
           LogicalType::VARCHAR, codec, Periodic,
           [](uint64_t g) {
             return g % 16 == 3 ? Value{absl::StrCat("value_", g % 997)}
                                : Value{""};
           },
           /*stored=*/true, irs::WriteTier::Flush, 2 * kLargeGroup + 517,
           kLargeGroup});
  }
}

inline void AllNullBlockCases(const CheckCase& check) {
  constexpr uint32_t kUnaligned = 1000;
  static_assert(kUnaligned % 64 != 0);
  const auto every_other_block = [](uint64_t g) {
    return (g / kUnaligned) % 2 == 0;
  };
  check({"numbers between all-null blocks", LogicalType::BIGINT,
         COMPRESSION_AUTO, every_other_block,
         [](uint64_t g) { return Int(LogicalType::BIGINT, (g * 7919) % 1000); },
         /*stored=*/false, irs::WriteTier::Flush, kRows, kUnaligned});
  check({"text between all-null blocks", LogicalType::VARCHAR, COMPRESSION_AUTO,
         every_other_block,
         [](uint64_t g) { return Value{absl::StrCat("v", g % 211)}; },
         /*stored=*/false, irs::WriteTier::Flush, kRows, kUnaligned});
  check({"a column that starts with all-null blocks", LogicalType::BIGINT,
         COMPRESSION_AUTO, [](uint64_t g) { return g >= 3 * kUnaligned + 17; },
         [](uint64_t g) { return Int(LogicalType::BIGINT, g % 50); },
         /*stored=*/false, irs::WriteTier::Flush, kRows, kUnaligned});
}

inline void UnalignedBlockCases(const CheckCase& check) {
  constexpr uint32_t kUnaligned = 1000;
  static_assert(STANDARD_VECTOR_SIZE % kUnaligned != 0);
  const std::string filler(40, 'w');
  for (const auto codec :
       {COMPRESSION_DICT_FSST, COMPRESSION_DICT_LZ4, COMPRESSION_FSST,
        COMPRESSION_LZ4, COMPRESSION_AUTO}) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(duckdb::CompressionTypeToString(codec), " ", shape);
    };
    check({name("categories"), LogicalType::VARCHAR, codec, Periodic,
           [](uint64_t g) { return Value{absl::StrCat("category_", g % 50)}; },
           /*stored=*/false, irs::WriteTier::Flush, kRows, kUnaligned});
    check({name("many values in no order"), LogicalType::VARCHAR, codec, All,
           [&](uint64_t g) {
             return Value{absl::StrCat("https://example.org/",
                                       Mix(Mix(g) % 3000), "/", filler)};
           },
           /*stored=*/false, irs::WriteTier::Flush, kRows, kUnaligned});
    check({name("values between null runs"), LogicalType::VARCHAR, codec,
           NullRuns,
           [](uint64_t g) { return Value{absl::StrCat("v", g % 211)}; },
           /*stored=*/false, irs::WriteTier::Flush, kRows, kUnaligned});
  }
  for (const auto codec :
       {COMPRESSION_RLE, COMPRESSION_BITPACKING, COMPRESSION_AUTO}) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(duckdb::CompressionTypeToString(codec), " ", shape);
    };
    check({name("runs"), LogicalType::BIGINT, codec, All,
           [](uint64_t g) { return Int(LogicalType::BIGINT, (g / 37) % 11); },
           /*stored=*/false, irs::WriteTier::Flush, kRows, kUnaligned});
    check({name("runs with nulls"), LogicalType::BIGINT, codec, Periodic,
           [](uint64_t g) { return Int(LogicalType::BIGINT, (g / 13) % 100); },
           /*stored=*/false, irs::WriteTier::Flush, kRows, kUnaligned});
    check(
      {name("values between null runs"), LogicalType::BIGINT, codec, NullRuns,
       [](uint64_t g) { return Int(LogicalType::BIGINT, (g * 7919) % 1000); },
       /*stored=*/false, irs::WriteTier::Flush, kRows, kUnaligned});
  }
}

}  // namespace tests::codecs
