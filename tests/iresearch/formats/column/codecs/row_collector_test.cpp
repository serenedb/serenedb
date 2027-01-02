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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/encoder_pool.hpp"
#include "iresearch/formats/column/codecs/row_collector.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;

struct Written {
  irs::codecs::Kind kind;
  irs::encoding::Buffer bytes;
  std::string stats;
};

using Feed = std::function<void(irs::codecs::RowCollector&)>;

Written Collect(const LogicalType& type, irs::Compression compression,
                const Feed& feed, bool reused) {
  const auto collector = irs::codecs::CollectorOf(type, /*has_sum=*/true);
  irs::codecs::Encoder encoder;
  std::unique_ptr<irs::encoding::PiecePool> pieces;
  if (reused) {
    duckdb::Vector other{type, 1};
    other.SetValue(0, Value{type});
    duckdb::FlatVector::SetSize(other, 1);
    collector->Add(other, 0, 1);
    collector->Clear();
  }
  feed(*collector);
  const auto written = collector->Write(
    {.compression = compression, .encoder = encoder, .pieces = pieces});
  return {written.kind, encoder.bytes, written.stats.ToString()};
}

duckdb::Vector Flat(const LogicalType& type, const std::vector<Value>& rows,
                    size_t from, size_t count) {
  duckdb::Vector flat{type, count};
  for (size_t i = 0; i != count; ++i) {
    flat.SetValue(i, rows[from + i]);
  }
  duckdb::FlatVector::SetSize(flat, count);
  return flat;
}

Feed InVectors(const LogicalType& type, const std::vector<Value>& rows) {
  return [&](irs::codecs::RowCollector& to) {
    for (size_t at = 0; at < rows.size(); at += STANDARD_VECTOR_SIZE) {
      const auto count =
        std::min<size_t>(rows.size() - at, STANDARD_VECTOR_SIZE);
      to.Add(Flat(type, rows, at, count), 0, count);
    }
  };
}

bool GetsDictionary(size_t rows, irs::Compression compression,
                    const std::function<std::string(uint64_t)>& text) {
  const LogicalType type = LogicalType::VARCHAR;
  std::vector<Value> values;
  for (uint64_t row = 0; row != rows; ++row) {
    values.emplace_back(text(row));
  }
  const auto written =
    Collect(type, compression, InVectors(type, values), false);
  EXPECT_EQ(irs::codecs::Kind::Texts, written.kind);
  return irs::codecs::PartHead::From(written.bytes.front()).dictionary;
}

void Check(const std::string& name, const LogicalType& type,
           const std::vector<Value>& rows) {
  const auto flat = InVectors(type, rows);
  const Feed uneven = [&](irs::codecs::RowCollector& to) {
    for (size_t at = 0, step = 0; at < rows.size(); ++step) {
      const auto count =
        std::min<size_t>(rows.size() - at, 1 + Mix(step) % 1500);
      const auto before = std::min<size_t>(at, 3);
      to.Add(Flat(type, rows, at - before, before + count), before, count);
      at += count;
    }
  };
  const Feed dictionaries = [&](irs::codecs::RowCollector& to) {
    for (size_t at = 0; at < rows.size(); at += STANDARD_VECTOR_SIZE) {
      const auto count =
        std::min<size_t>(rows.size() - at, STANDARD_VECTOR_SIZE);
      std::vector<Value> entries;
      duckdb::SelectionVector codes{count};
      for (size_t i = 0; i != count; ++i) {
        const auto& value = rows[at + i];
        size_t entry = 0;
        while (entry != entries.size() &&
               !Value::NotDistinctFrom(entries[entry], value)) {
          ++entry;
        }
        if (entry == entries.size()) {
          entries.push_back(value);
        }
        codes.set_index(i, entry);
      }
      const auto dictionary = Flat(type, entries, 0, entries.size());
      duckdb::Vector chosen{type, count};
      chosen.Slice(dictionary, codes, count);
      to.Add(chosen, 0, count);
    }
  };
  const Feed constants = [&](irs::codecs::RowCollector& to) {
    for (size_t at = 0; at < rows.size();) {
      size_t end = at + 1;
      while (end != rows.size() && end - at != STANDARD_VECTOR_SIZE &&
             Value::NotDistinctFrom(rows[at], rows[end])) {
        ++end;
      }
      const duckdb::Vector same{rows[at], duckdb::count_t(end - at)};
      to.Add(same, 0, end - at);
      at = end;
    }
  };
  for (const auto compression : kCompressions) {
    SCOPED_TRACE(
      absl::StrCat(name, ", compression ", static_cast<int>(compression.kind)));
    const auto expected = Collect(type, compression, flat, false);
    const std::vector<std::pair<std::string, const Feed*>> others{
      {"the same again after other rows", &flat},
      {"chunks of any size", &uneven},
      {"dictionaries", &dictionaries},
      {"constants", &constants},
    };
    for (const auto& [how, feed] : others) {
      SCOPED_TRACE(how);
      const auto got = Collect(type, compression, *feed, feed == &flat);
      ASSERT_EQ(expected.kind, got.kind);
      ASSERT_EQ(expected.stats, got.stats);
      ASSERT_EQ(expected.bytes, got.bytes);
    }
  }
}

std::vector<Value> Rows(const LogicalType& type, size_t count,
                        const std::function<Value(uint64_t)>& value,
                        uint64_t null_every) {
  std::vector<Value> rows;
  for (uint64_t row = 0; row != count; ++row) {
    rows.push_back(null_every != 0 && Mix(row / 5) % null_every == 0
                     ? Value{type}
                     : value(row / 3).DefaultCastAs(type));
  }
  return rows;
}

TEST(RowCollectorTest, TheSameRowsGiveTheSameBytesHoweverTheyArrive) {
  const std::vector<std::pair<LogicalType, std::function<Value(uint64_t)>>>
    types{
      {LogicalType::BOOLEAN,
       [](uint64_t g) { return Value::BOOLEAN(Mix(g) % 3 == 0); }},
      {LogicalType::TINYINT,
       [](uint64_t g) {
         return Value::TINYINT(static_cast<int8_t>(Mix(g) % 90) - 45);
       }},
      {LogicalType::INTEGER,
       [](uint64_t g) {
         return Value::INTEGER(static_cast<int32_t>(g * 40 + Mix(g) % 40));
       }},
      {LogicalType::BIGINT,
       [](uint64_t g) {
         return Value::BIGINT(static_cast<int64_t>(Mix(Mix(g) % 150)));
       }},
      {LogicalType::DOUBLE,
       [](uint64_t g) {
         return Value::DOUBLE(static_cast<double>(Mix(g) % 5000) / 100);
       }},
      {LogicalType::HUGEINT,
       [](uint64_t g) {
         return Value::HUGEINT(
           duckdb::hugeint_t{static_cast<int64_t>(g % 7), Mix(g % 40)});
       }},
      {LogicalType::INTERVAL,
       [](uint64_t g) {
         return Value::INTERVAL(static_cast<int32_t>(g % 3), 0,
                                static_cast<int64_t>(g) * 1000);
       }},
      {LogicalType::VARCHAR,
       [](uint64_t g) {
         return Value{
           absl::StrCat("a category with a longer name ", Mix(g) % 60)};
       }},
      {LogicalType::VARCHAR,
       [](uint64_t g) {
         return Value{absl::StrCat("https://example.org/", Mix(g))};
       }},
  };
  for (const auto& [type, value] : types) {
    for (const uint64_t null_every : {0, 10, 2}) {
      const auto name =
        absl::StrCat(type.ToString(), ", a null in ", null_every);
      ASSERT_NO_FATAL_FAILURE(
        Check(name, type, Rows(type, 9000, value, null_every)));
    }
  }
}

TEST(TextDictionaryTest, IsKeptWhereItSavesMoreThanItsCodesTake) {
  const auto random = [](uint64_t seed) {
    return absl::StrCat(absl::Hex(Mix(seed), absl::kZeroPad16),
                        absl::Hex(Mix(~seed), absl::kZeroPad16));
  };
  for (const auto compression :
       {irs::Compression::Default, irs::Compression::Compact}) {
    SCOPED_TRACE(static_cast<int>(compression.kind));
    const auto gets = [&](size_t rows, auto&& text) {
      return GetsDictionary(rows, compression, text);
    };
    EXPECT_TRUE(gets(8192, [&](uint64_t row) { return random(row % 1000); }));
    EXPECT_TRUE(gets(8192, [&](uint64_t row) { return random(row * 5 / 8); }));
    EXPECT_FALSE(gets(8192, random));
    EXPECT_TRUE(gets(8192, [&](uint64_t row) {
      const auto place = row * 4099 % 8192;
      return absl::StrCat(random(place / 4), random(place / 4 + 10000), place);
    }));
    EXPECT_FALSE(gets(5, random));
    EXPECT_FALSE(gets(2, random));
    EXPECT_TRUE(gets(100, [&](uint64_t row) { return random(row % 60); }));
    EXPECT_FALSE(gets(100, [](uint64_t row) {
      return std::string(1, static_cast<char>('A' + row % 60));
    }));
  }
}

}  // namespace
