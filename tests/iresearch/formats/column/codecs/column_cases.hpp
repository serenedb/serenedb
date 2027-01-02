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
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <functional>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"

namespace tests::codecs {

using duckdb::LogicalType;
using duckdb::Value;
using tests::kCompressions;

inline constexpr irs::field_id kField = 3;
inline constexpr std::string_view kSeg = "seg";
inline constexpr uint32_t kRgSize = 4096;
inline constexpr uint64_t kRows = 3 * kRgSize + 517;
inline constexpr uint32_t kLargeGroup = 40000;

struct Case {
  std::string name;
  LogicalType type;
  std::function<bool(uint64_t)> valid;
  std::function<Value(uint64_t)> value;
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

inline Value SomeValue(const LogicalType& type, uint64_t k = 1) {
  const auto small = static_cast<int64_t>(k % 100);
  switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN:
      return Value::BOOLEAN(k % 2 == 1);
    case duckdb::LogicalTypeId::DATE:
      return Value::DATE(duckdb::date_t{static_cast<int32_t>(small)});
    case duckdb::LogicalTypeId::TIME:
      return Value::TIME(duckdb::dtime_t{small * 1000000});
    case duckdb::LogicalTypeId::TIMESTAMP:
      return Value::TIMESTAMP(duckdb::timestamp_t{small * 1000000});
    case duckdb::LogicalTypeId::INTERVAL:
      return Value::INTERVAL(static_cast<int32_t>(small % 12),
                             static_cast<int32_t>(small % 28), small * 1000);
    case duckdb::LogicalTypeId::UUID:
      return Value::UUID(duckdb::hugeint_t{static_cast<int64_t>(Mix(k)), k});
    case duckdb::LogicalTypeId::VARCHAR:
      return Value{absl::StrCat("text ", k)};
    case duckdb::LogicalTypeId::BLOB:
      return Value::BLOB_RAW(absl::StrCat("bytes ", k));
    default:
      return Int(type, small);
  }
}

inline Value NearMaximum(const LogicalType& type, uint64_t below) {
  if (type.id() == duckdb::LogicalTypeId::UHUGEINT) {
    return Value::UHUGEINT(
      Value::MaximumValue(type).GetValue<duckdb::uhugeint_t>() -
      duckdb::uhugeint_t{below});
  }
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

inline void AppendRows(irs::ColumnWriter& column, const LogicalType& type,
                       const std::vector<Value>& rows) {
  for (uint64_t pos = 0; pos < rows.size();) {
    const auto take =
      std::min<duckdb::idx_t>(rows.size() - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector v{type, STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t k = 0; k < take; ++k) {
      v.SetValue(k, rows[pos + k]);
    }
    duckdb::FlatVector::SetSize(v, take);
    column.Append(v, take);
    pos += take;
  }
}

inline void WriteCase(const tests::IndexDir& dir, const Case& c,
                      const std::vector<Value>& rows,
                      irs::Compression compression) {
  irs::ColWriter w{dir.Tracker(kSeg)};
  AppendRows(
    w.OpenColumn(kField, c.type,
                 {.row_group_size = c.rg_size, .compression = compression}),
    c.type, rows);
  w.Commit(0);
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

inline void IntegerCases(const CheckCase& check) {
  for (const auto& type : IntegerTypes()) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(type.ToString(), " ", shape);
    };
    const auto item = [&](uint64_t v) {
      return Int(type, static_cast<int64_t>(v));
    };
    check({name("close values"), type, Periodic,
           [&](uint64_t g) { return item((g * 7919) % 100); }});
    check({name("a value per block"), type, All,
           [&](uint64_t g) { return item((g / 1024) % 3); }});
    check({name("long runs between null runs"), type, NullRuns,
           [&](uint64_t g) { return item(7 + (g / 3000) % 2); }});
    check({name("mostly null"), type, Rare,
           [&](uint64_t g) { return item(g % 77); }});
    check({name("the whole range"), type, All,
           [&](uint64_t g) { return Wide(type, g); }});
    check({name("the whole range with nulls"), type, Periodic,
           [&](uint64_t g) { return Wide(type, g); }});
    check({name("near the maximum"), type, Periodic,
           [&](uint64_t g) { return NearMaximum(type, Mix(g) % 28); }});
    check({name("steps"), type, All,
           [&](uint64_t g) { return item(3 + (g % 2048) % 40 * 3); }});
    check({name("steps with noise"), type, All, [&](uint64_t g) {
             return item((g % 2048) % 50 * 2 + (g * 7919) % 2);
           }});
    check({name("a short last group counting up"), type, All,
           [&](uint64_t g) {
             return item(g < kRgSize ? (g * 7919) % 100 : g - kRgSize);
           },
           kRgSize + 100});
    check({name("runs"), type, All,
           [&](uint64_t g) { return item((g / 37) % 11); }});
    check({name("runs with nulls"), type, Periodic,
           [&](uint64_t g) { return item((g / 13) % 100); }});
    check({name("runs longer than a vector"), type, All,
           [&](uint64_t g) { return item(g / 5000); }});
    check({name("runs that turn single"), type, All, [&](uint64_t g) {
             return item(g % kRgSize < 3000 ? g / 500 : g % 90);
           }});
    check({name("few values of the whole range"), type, Periodic,
           [&](uint64_t g) { return Wide(type, Mix(g) % 50); }});
    check({name("runs of values of the whole range"), type, Periodic,
           [&](uint64_t g) { return Wide(type, (g / 50) % 7); }});
    check({name("mostly one value"), type, All, [&](uint64_t g) {
             return Mix(g) % 60 == 0 ? Wide(type, g) : item(5);
           }});
    if (duckdb::GetTypeIdSize(type.InternalType()) == 1) {
      continue;
    }
    check({name("even steps"), type, All,
           [&](uint64_t g) { return item(11 + (g % 2048) * 3); }});
    check({name("falling steps with nulls"), type, Periodic, [&](uint64_t g) {
             return item(20000 - (g % 2048) * 7 - (g * 31) % 3);
           }});
    check({name("sorted"), type, All,
           [&](uint64_t g) { return item(g + (g * 7919) % 2); }});
    check({name("300 values of the whole range"), type, All,
           [&](uint64_t g) { return Wide(type, Mix(g) % 300); }});
    check(
      {name("other values in every block"), type, Periodic,
       [&](uint64_t g) { return Wide(type, g / 1024 * 1000 + Mix(g) % 9); }});
    check({name("multiples"), type, All,
           [&](uint64_t g) { return item(7 + Mix(g) % 60 * 500); }});
  }
}

inline void EdgeCases(const CheckCase& check) {
  for (const LogicalType type :
       {LogicalType::SMALLINT, LogicalType::INTEGER, LogicalType::BIGINT}) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(type.ToString(), " ", shape);
    };
    const auto size = duckdb::GetTypeIdSize(type.InternalType());
    const int64_t step = size == sizeof(int16_t)   ? 31
                         : size == sizeof(int32_t) ? 2'090'000
                                                   : 9'000'000'000'000'000;
    const auto lowest = Value::MinimumValue(type).GetValue<int64_t>();
    const auto highest = Value::MaximumValue(type).GetValue<int64_t>();
    check({name("a sawtooth across the range"), type, All, [&](uint64_t g) {
             return Int(type,
                        static_cast<int64_t>(
                          static_cast<uint64_t>(lowest) + 1 +
                          g % 2048 * static_cast<uint64_t>(step) + Mix(g) % 2));
           }});
    check({name("falling to the minimum"), type, All, [&](uint64_t g) {
             return Int(type, lowest + 8200 -
                                static_cast<int64_t>(g % 2048) * 4 +
                                static_cast<int64_t>(Mix(g) % 4));
           }});
    check({name("rising to the maximum"), type, All, [&](uint64_t g) {
             return Int(type, highest - 8200 +
                                static_cast<int64_t>(g % 2048) * 4 -
                                static_cast<int64_t>(Mix(g) % 4));
           }});
    check({name("the ends of the range"), type, Periodic, [&](uint64_t g) {
             return Int(type, Mix(g) % 2 == 0 ? lowest : highest);
           }});
  }
  check({"BIGINT one step as wide as the type", LogicalType::BIGINT, All,
         [](uint64_t g) {
           constexpr int64_t kLow = -4'700'000'000'000'000'000;
           constexpr int64_t kJump = std::numeric_limits<int64_t>::max() - 1000;
           const auto p = static_cast<int64_t>(g % 2048);
           return Value::BIGINT(kLow + p + (p < 1024 ? 0 : kJump - 1));
         }});
  for (const LogicalType type : {LogicalType::HUGEINT, LogicalType::UHUGEINT}) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(type.ToString(), " ", shape);
    };
    const auto halves = [&](uint64_t k) {
      return Value::HUGEINT(duckdb::hugeint_t{static_cast<int64_t>(k), Mix(k)})
        .DefaultCastAs(type);
    };
    check({name("runs in two halves"), type, All,
           [&](uint64_t g) { return halves((g / 37) % 11); }});
    check({name("long runs in two halves"), type, Periodic,
           [&](uint64_t g) { return halves(g / 5000); }});
    check({name("few values in two halves"), type, All,
           [&](uint64_t g) { return halves(Mix(g) % 40); }});
  }
}

inline void FloatCases(const CheckCase& check) {
  for (const LogicalType type : {LogicalType::FLOAT, LogicalType::DOUBLE}) {
    const bool single = type.id() == duckdb::LogicalTypeId::FLOAT;
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(type.ToString(), " ", shape);
    };
    const auto item = [&](double v) {
      return single ? Value::FLOAT(static_cast<float>(v)) : Value::DOUBLE(v);
    };
    const auto bits = [&](uint64_t offset) {
      return single ? Value::FLOAT(std::bit_cast<float>(
                        static_cast<uint32_t>(0x3f800000 + offset)))
                    : Value::DOUBLE(
                        std::bit_cast<double>(0x3ff0000000000000ULL + offset));
    };
    for (const auto valid : {All, Periodic, NullRuns}) {
      check({name("decimals"), type, valid, [&](uint64_t g) {
               return item(static_cast<double>(g % 10000) / 100.0);
             }});
      check({name("decimals with others"), type, valid, [&](uint64_t g) {
               return g % 101 == 0
                        ? item(std::sqrt(static_cast<double>(g)) * 1.000001)
                        : item(static_cast<double>(g % 1000) / 10.0);
             }});
      check({name("a value per block"), type, valid,
             [&](uint64_t g) { return item(g % 4096 < 2048 ? 2.5 : 3.25); }});
      check({name("every bit in use"), type, valid, [&](uint64_t g) {
               return item(std::sin(static_cast<double>(g)) * 12345.678901234);
             }});
      check(
        {name("every bit in use with others"), type, valid, [&](uint64_t g) {
           return g % 97 == 0 ? item(-1e30 * static_cast<double>(g + 1))
                              : item(std::sin(static_cast<double>(g)));
         }});
    }
    check({name("close bit patterns"), type, All,
           [&](uint64_t g) { return bits(Mix(g) % 200); }});
    check({name("spread bit patterns"), type, All, [&](uint64_t g) {
             return bits(Mix(g) % (single ? 40000 : uint64_t{4000000000}));
           }});
    check({name("quarters"), type, Periodic, [&](uint64_t g) {
             return item(static_cast<double>(g / 100 + Mix(g) % 3) / 4);
           }});
    check({name("sevenths"), type, All, [&](uint64_t g) {
             return item(static_cast<double>(Mix(g) % 1000003) / 7);
           }});
    check({name("runs"), type, NullRuns, [&](uint64_t g) {
             return item(static_cast<double>((g / 37) % 11) / 3);
           }});
    check({name("300 values"), type, All, [&](uint64_t g) {
             return item(static_cast<double>(Mix(Mix(g) % 300) % 1000003) / 7);
           }});
    check({name("a value past the integers"), type, All, [&](uint64_t g) {
             return g % 4 == 0 ? item(9223372036854774784.0)
                               : item(static_cast<double>(g % 1000));
           }});
    if (single) {
      continue;
    }
    check({name("digits near the limit"), type, All, [&](uint64_t g) {
             return item(0x1p63 - 0x1p20 * static_cast<double>(1 + g % 1000));
           }});
    for (const double edge :
         {2147483647.0, 2147483648.0, -2147482625.0, -2147482626.0}) {
      check({name("integers on and past the 32-bit limits"), type, All,
             [&, edge](uint64_t g) {
               return item(edge - static_cast<double>(g % 1024));
             }});
    }
  }
}

inline void BooleanCases(const CheckCase& check) {
  struct Bits {
    std::string_view name;
    std::function<bool(uint64_t)> at;
  };
  const auto irregular = [](uint64_t g) { return Mix(g) % 2 == 0; };
  const std::vector<Bits> valid{
    {"all", All},
    {"irregular", irregular},
    {"runs", NullRuns},
    {"rare", Rare},
    {"few", [](uint64_t g) { return g % 700 != 3; }},
    {"frequent", Periodic},
    {"another kind per vector",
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
    {"another kind per vector",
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
             LogicalType::BOOLEAN, rows.at,
             [&](uint64_t g) { return Value::BOOLEAN(bits.at(g)); }});
    }
  }
}

inline void ConstantCases(const CheckCase& check) {
  auto types = IntegerTypes();
  types.insert(types.end(), {LogicalType::FLOAT, LogicalType::DOUBLE,
                             LogicalType::BOOLEAN, LogicalType::VARCHAR,
                             LogicalType::DATE, LogicalType::DECIMAL(9, 2)});
  for (const auto& type : types) {
    const auto name = [&](std::string_view shape) {
      return absl::StrCat(type.ToString(), " ", shape);
    };
    const auto value = type.id() == duckdb::LogicalTypeId::DATE
                         ? Value::DATE(duckdb::date_t{42})
                         : Int(type, 1);
    for (const auto valid : {All, Periodic, NullRuns, FirstRowsNull}) {
      check({name("constant"), type, valid, [=](uint64_t) { return value; }});
    }
    check({name("only nulls"), type, [](uint64_t) { return false; },
           [=](uint64_t) { return value; }});
  }
  check({"a long constant text", LogicalType::VARCHAR, All,
         [](uint64_t) { return Value{std::string(5000, 'w')}; }});
  check({"INTERVAL constant", LogicalType::INTERVAL, All,
         [](uint64_t) { return Value::INTERVAL(1, 2, 3); }});
}

inline void OtherTypeCases(const CheckCase& check) {
  const auto cast = [&](const LogicalType& type, std::string_view shape,
                        std::function<Value(uint64_t)> value) {
    for (const auto valid : {All, Periodic, NullRuns}) {
      check({absl::StrCat(type.ToString(), " ", shape), type, valid,
             [=](uint64_t g) { return value(g).DefaultCastAs(type); }});
    }
  };
  check({"INTERVAL mixed", LogicalType::INTERVAL, Periodic, [](uint64_t g) {
           return Value::INTERVAL(static_cast<int32_t>(g % 12),
                                  static_cast<int32_t>(g % 28),
                                  static_cast<int64_t>(g) * 1000);
         }});
  check({"INTERVAL negative", LogicalType::INTERVAL, All, [](uint64_t g) {
           return Value::INTERVAL(-static_cast<int32_t>(g % 5),
                                  static_cast<int32_t>(g % 400) - 200,
                                  -static_cast<int64_t>(Mix(g) >> 20));
         }});
  cast(LogicalType::DATE, "days", [](uint64_t g) {
    return Value::DATE(duckdb::date_t{static_cast<int32_t>(9000 + g / 40)});
  });
  cast(LogicalType::TIME, "seconds", [](uint64_t g) {
    return Value::TIME(
      duckdb::dtime_t{static_cast<int64_t>(Mix(g) % 86400) * 1000000});
  });
  cast(LogicalType::TIMESTAMP, "events", [](uint64_t g) {
    return Value::TIMESTAMP(duckdb::timestamp_t{
      1700000000000000 + static_cast<int64_t>(g * 250000 + Mix(g) % 200000)});
  });
  cast(LogicalType::DECIMAL(4, 1), "prices", [](uint64_t g) {
    return Value::DECIMAL(static_cast<int16_t>(Mix(g) % 9000), 4, 1);
  });
  cast(LogicalType::DECIMAL(9, 2), "prices", [](uint64_t g) {
    return Value::DECIMAL(static_cast<int32_t>(Mix(g) % 100000), 9, 2);
  });
  cast(LogicalType::DECIMAL(18, 2), "prices", [](uint64_t g) {
    return Value::DECIMAL(static_cast<int64_t>(Mix(g) % 10000000), 18, 2);
  });
  cast(LogicalType::DECIMAL(38, 2), "prices", [](uint64_t g) {
    return Value::DECIMAL(duckdb::hugeint_t{static_cast<int64_t>(Mix(g) >> 9)},
                          38, 2);
  });
  cast(LogicalType::UUID, "random", [](uint64_t g) {
    return Value::UUID(
      duckdb::hugeint_t{static_cast<int64_t>(Mix(g)), Mix(g + 7)});
  });
}

inline void TextCases(const CheckCase& check) {
  const std::string filler(400, 'w');
  const auto text = [&](std::string name, std::function<bool(uint64_t)> valid,
                        std::function<std::string(uint64_t)> value,
                        uint64_t rows = kRows, uint32_t rg_size = kRgSize) {
    check({std::move(name), LogicalType::VARCHAR, std::move(valid),
           [value = std::move(value)](uint64_t g) { return Value{value(g)}; },
           rows, rg_size});
  };
  text("categories", Periodic,
       [](uint64_t g) { return absl::StrCat("category_", g % 50); });
  text("one of two", All, [](uint64_t g) { return g % 3 == 0 ? "yes" : "no"; });
  text("runs of categories", NullRuns,
       [](uint64_t g) { return absl::StrCat("category_", g / 200 % 9); });
  text("addresses", All, [](uint64_t g) {
    return absl::StrCat("https://example.org/items/", g * 7919, "/detail");
  });
  text("long and empty", NullRuns, [&](uint64_t g) {
    return g % 5 == 0 ? std::string{}
                      : absl::StrCat(g % 211, "-", filler, Mix(g % 300));
  });
  text("mostly null", Rare,
       [](uint64_t g) { return absl::StrCat("v", g % 9); });
  text("only empty", Periodic, [](uint64_t) { return std::string{}; });
  text("many values in no order", All, [&](uint64_t g) {
    return absl::StrCat("https://example.org/", Mix(Mix(g) % 3000), "/",
                        std::string_view{filler}.substr(0, 40));
  });
  text(
    "half of a large dictionary", All,
    [](uint64_t g) { return absl::StrCat("entry_", g % 9901); },
    2 * kLargeGroup + 517, kLargeGroup);
  text(
    "mostly empty", Periodic,
    [](uint64_t g) {
      return g % 16 == 3 ? absl::StrCat("value_", g % 997) : std::string{};
    },
    2 * kLargeGroup + 517, kLargeGroup);
  text("words of several languages", Periodic, [](uint64_t g) {
    return absl::StrCat("Straße \xD0\x9C\xD0\xB8\xD1\x80 ", Mix(g) % 200,
                        " \xE6\x97\xA5\xE6\x9C\xAC");
  });
  text("sizes around the inlined ones", All, [&](uint64_t g) {
    return absl::StrCat(std::string_view{filler}.substr(0, 9 + g % 7),
                        Mix(g) % 10);
  });
  text("the same letter with a number", All, [&](uint64_t g) {
    return absl::StrCat(std::string(200, static_cast<char>('a' + g % 3)), g);
  });
  text(
    "two thirds in no order", [](uint64_t g) { return Mix(g) % 3 != 0; },
    [](uint64_t g) { return absl::StrCat("row ", Mix(g) % 5000, " of all"); });
  text(
    "a null after every few",
    [](uint64_t g) { return g % 2048 % (3 + g / 2048) != 1; },
    [](uint64_t g) { return absl::StrCat("text ", g, " between nulls"); });
  const auto blob = [&](std::string name, std::function<bool(uint64_t)> valid,
                        std::function<std::string(uint64_t)> value) {
    check({std::move(name), LogicalType::BLOB, std::move(valid),
           [value = std::move(value)](uint64_t g) {
             const auto bytes = value(g);
             return Value::BLOB(
               reinterpret_cast<duckdb::const_data_ptr_t>(bytes.data()),
               bytes.size());
           }});
  };
  blob("random bytes", Periodic, [](uint64_t g) {
    std::string bytes(Mix(g) % 40, 0);
    for (size_t i = 0; i != bytes.size(); ++i) {
      bytes[i] = static_cast<char>(Mix(g + i));
    }
    return bytes;
  });
  blob("bytes of ones", All, [](uint64_t g) {
    return absl::StrCat(std::string(g % 9, '\xFF'), "row ", g % 400,
                        std::string(g % 4, '\xFF'));
  });
}

inline std::string Digits(uint64_t value, size_t width, uint64_t base,
                          std::string_view digits) {
  std::string out(width, digits[0]);
  for (size_t at = width; at-- != 0; value /= base) {
    out[at] = digits[value % base];
  }
  return out;
}

inline std::string Decimal(uint64_t value, size_t width) {
  return Digits(value, width, 10, "0123456789");
}

inline std::string Hex(uint64_t value, size_t width) {
  return Digits(value, width, 16, "0123456789abcdef");
}

inline void ShapedTextCases(const CheckCase& check) {
  const auto text = [&](std::string name, std::function<bool(uint64_t)> valid,
                        std::function<std::string(uint64_t)> value) {
    check({std::move(name), LogicalType::VARCHAR, std::move(valid),
           [value = std::move(value)](uint64_t g) { return Value{value(g)}; }});
  };
  const auto uuid = [](uint64_t g) {
    return absl::StrCat(Hex(Mix(g), 8), "-", Hex(Mix(g + 1), 4), "-4",
                        Hex(Mix(g + 2), 3), "-", Hex(Mix(g + 3), 4), "-",
                        Hex(Mix(g + 4), 12));
  };
  const auto order = [](uint64_t g) {
    return absl::StrCat("order/", Decimal(g * 37, 9), "/line-",
                        Decimal(Mix(g) % 100, 2), "?ref=", Hex(Mix(g), 16));
  };
  text("ids", All, uuid);
  text("ids with nulls", Periodic, uuid);
  text("ids that repeat", Periodic,
       [&](uint64_t g) { return uuid(Mix(g) % 900); });
  text("ids in upper case", All, [](uint64_t g) {
    return absl::StrCat("{", Digits(Mix(g), 16, 16, "0123456789ABCDEF"), "}");
  });
  text("ids of 32 letters", NullRuns, [](uint64_t g) {
    return absl::StrCat(
      Digits(Mix(g), 13, 32, "234567abcdefghijklmnopqrstuvwxyz"),
      Digits(Mix(g + 1), 7, 32, "234567abcdefghijklmnopqrstuvwxyz"));
  });
  text("several numbers in a frame", Periodic, order);
  text("times", All, [](uint64_t g) {
    return absl::StrCat(
      "2026-", Decimal(1 + g / 5000, 2), "-", Decimal(1 + g / 200 % 28, 2), " ",
      Decimal(g / 60 % 24, 2), ":", Decimal(g % 60, 2), ":",
      Decimal(Mix(g) % 60, 2), ".", Decimal(Mix(g) % 1000, 3), "+00");
  });
  text("nothing but digits", All,
       [](uint64_t g) { return Decimal(Mix(g), 19); });
  text("a digit at each end", Periodic, [](uint64_t g) {
    return absl::StrCat(g % 10, " in the middle ", Mix(g) % 10);
  });
  for (const size_t width : {1, 7, 8, 9, 10, 17, 18, 20}) {
    text(absl::StrCat(width, " digits"), All, [=](uint64_t g) {
      return absl::StrCat("n", Decimal(Mix(g), width), "n");
    });
  }
  for (const size_t width : {1, 3, 8, 9, 16, 17, 32}) {
    text(absl::StrCat(width, " digits of sixteen"), All, [=](uint64_t g) {
      return absl::StrCat(Hex(Mix(g), width / 2),
                          Hex(Mix(g + 1), width - width / 2));
    });
  }
  for (const size_t width : {1, 5, 6, 7, 12, 13, 26}) {
    text(absl::StrCat(width, " digits of thirty-two"), All, [=](uint64_t g) {
      constexpr std::string_view kLetters = "234567abcdefghijklmnopqrstuvwxyz";
      return absl::StrCat(Digits(Mix(g), width / 2, 32, kLetters), "/",
                          Digits(Mix(g + 1), width - width / 2, 32, kLetters));
    });
  }
  text("more numbers than a shape may hold", All, [](uint64_t g) {
    std::string out;
    for (uint64_t i = 0; i != 20; ++i) {
      absl::StrAppend(&out, "v", i % 10, "=", Decimal(Mix(g + i), 3), ";");
    }
    return out;
  });
  text("others that have a shape of their own", Periodic, [&](uint64_t g) {
    return Mix(g) % 6 != 0       ? order(g)
           : Mix(g + 5) % 6 != 0 ? uuid(g)
                                 : absl::StrCat("neither ", g % 700);
  });
  text("a dictionary of shapes with others", Periodic, [&](uint64_t g) {
    const auto k = Mix(g) % 1200;
    return k % 7 == 0 ? absl::StrCat("order/", k, " was lost") : order(k);
  });
  text("a shape with others among them", Periodic, [&](uint64_t g) {
    return Mix(g) % 9 == 0 ? absl::StrCat("no order at ", g) : order(g);
  });
  text("others at the ends of pages", All, [&](uint64_t g) {
    const auto at = g % 1024;
    return at == 0 || at == 127 || at == 128 || at == 1023
             ? absl::StrCat(uuid(g), " and more")
             : uuid(g);
  });
  text("others of the same size", All, [&](uint64_t g) {
    auto out = order(g);
    if (g % 100 == 7) {
      out[Mix(g) % out.size()] = '~';
    }
    return out;
  });
  text("others that are empty or long", All, [&](uint64_t g) {
    return g % 50 == 0   ? std::string{}
           : g % 50 == 1 ? std::string(700, 'l')
                         : uuid(g);
  });
  text("a shape that ends within the row group", All, [&](uint64_t g) {
    return g % kRgSize < 3500 ? uuid(g) : absl::StrCat("then ", Mix(g));
  });
  check({"bytes of one shape", LogicalType::BLOB, Periodic, [&](uint64_t g) {
           return Value::BLOB_RAW(absl::StrCat("\xFF\x01", uuid(g), "\x80"));
         }});
}

inline void OddBlockCases(const CheckCase& check) {
  constexpr uint32_t kUnaligned = 1000;
  static_assert(kUnaligned % 64 != 0);
  static_assert(STANDARD_VECTOR_SIZE % kUnaligned != 0);
  const std::string filler(40, 'w');
  const auto every_other = [](uint64_t g) { return g / kUnaligned % 2 == 0; };
  const auto odd = [&](std::string name, const LogicalType& type,
                       std::function<bool(uint64_t)> valid,
                       std::function<Value(uint64_t)> value) {
    check({std::move(name), type, std::move(valid), std::move(value), kRows,
           kUnaligned});
  };
  const auto number = [](uint64_t v) {
    return Value::BIGINT(static_cast<int64_t>(v));
  };
  odd("numbers between blocks of nulls", LogicalType::BIGINT, every_other,
      [=](uint64_t g) { return number((g * 7919) % 1000); });
  odd("texts between blocks of nulls", LogicalType::VARCHAR, every_other,
      [](uint64_t g) { return Value{absl::StrCat("v", g % 211)}; });
  odd(
    "a column that starts with blocks of nulls", LogicalType::BIGINT,
    [](uint64_t g) { return g >= 3 * kUnaligned + 17; },
    [=](uint64_t g) { return number(g % 50); });
  odd("categories in short groups", LogicalType::VARCHAR, Periodic,
      [](uint64_t g) { return Value{absl::StrCat("category_", g % 50)}; });
  odd("addresses in short groups", LogicalType::VARCHAR, All, [&](uint64_t g) {
    return Value{
      absl::StrCat("https://example.org/", Mix(Mix(g) % 3000), "/", filler)};
  });
  odd("texts between null runs", LogicalType::VARCHAR, NullRuns,
      [](uint64_t g) { return Value{absl::StrCat("v", g % 211)}; });
  odd("runs in short groups", LogicalType::BIGINT, All,
      [=](uint64_t g) { return number((g / 37) % 11); });
  odd("runs with nulls in short groups", LogicalType::BIGINT, Periodic,
      [=](uint64_t g) { return number((g / 13) % 100); });
  odd("numbers between null runs", LogicalType::BIGINT, NullRuns,
      [=](uint64_t g) { return number((g * 7919) % 1000); });
}

inline uint64_t VisitTime(uint64_t row) noexcept {
  constexpr uint64_t kDay = 86400;
  constexpr uint64_t kPages = 20;
  return (15000 + row / 4000) * kDay + Mix(row / kPages) % kDay +
         row % kPages * 30 + Mix(row) % 30;
}

inline void LargeGroupCases(const CheckCase& check) {
  const auto large = [&](std::string name, const LogicalType& type,
                         std::function<bool(uint64_t)> valid,
                         std::function<Value(uint64_t)> value) {
    check({std::move(name), type, std::move(valid), std::move(value),
           kLargeGroup + 1031, kLargeGroup});
  };
  const auto number = [](uint64_t v) {
    return Value::BIGINT(static_cast<int64_t>(v));
  };
  large("one long run", LogicalType::BIGINT, All,
        [=](uint64_t g) { return number(g < 33000 ? 3 : g / 2 % 50); });
  large("a rising counter with gaps", LogicalType::BIGINT, Periodic,
        [=](uint64_t g) { return number(g * 1000 + Mix(g) % 900); });
  large("seconds of days", LogicalType::BIGINT, All, [=](uint64_t g) {
    return number((15000 + g / 3000) * 86400 + Mix(g) % 86400);
  });
  large("visits of days", LogicalType::BIGINT, Periodic,
        [=](uint64_t g) { return number(VisitTime(g)); });
  large("pages of hosts", LogicalType::VARCHAR, Periodic, [](uint64_t g) {
    return Value{
      absl::StrCat("https://host-", g / 2500, "/page-", Mix(g) % 40)};
  });
  large("a pattern of seven", LogicalType::INTEGER, All, [](uint64_t g) {
    return Value::INTEGER(
      static_cast<int32_t>(g / 7 * 100 + Mix(g % 7) % 100000));
  });
  large("skewed", LogicalType::UBIGINT, NullRuns,
        [](uint64_t g) { return Value::UBIGINT(Mix(g) >> Mix(g + 1) % 64); });
  large("ten thousand values", LogicalType::BIGINT, Periodic,
        [=](uint64_t g) { return number(Mix(Mix(g) % 10000) >> 1); });
  large("prices", LogicalType::DOUBLE, Periodic, [](uint64_t g) {
    return Value::DOUBLE(static_cast<double>(Mix(g) % 1000000) / 100);
  });
}

}  // namespace tests::codecs
