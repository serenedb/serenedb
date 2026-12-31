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
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/meta/enum_name.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/column_filter.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;
using irs::ColumnBlockMeta;
using irs::codecs::Kind;

constexpr irs::field_id kAfter = kField + 1;
constexpr std::string_view kDamaged = "damaged";

struct Damage {
  std::string name;
  std::function<void(ColumnBlockMeta&)> make;
};

std::vector<Damage> DamagesOf(std::string_view what,
                              uint64_t ColumnBlockMeta::* size) {
  const auto damage = [&](std::string_view how, auto&& make) {
    return Damage{absl::StrCat(what, how),
                  [=](ColumnBlockMeta& block) { make(block.*size); }};
  };
  return {
    damage(" one less", [](uint64_t& n) { n -= 1; }),
    damage(" one more", [](uint64_t& n) { n += 1; }),
    damage(" eight less",
           [](uint64_t& n) { n -= std::min<uint64_t>(n - 1, 8); }),
    damage(" eight more", [](uint64_t& n) { n += 8; }),
    damage(" 64 less", [](uint64_t& n) { n -= std::min<uint64_t>(n - 1, 64); }),
    damage(" 64 more", [](uint64_t& n) { n += 64; }),
    damage(" halved", [](uint64_t& n) { n = (n + 1) / 2; }),
    damage(" doubled", [](uint64_t& n) { n *= 2; }),
  };
}

using Choose = std::function<ColumnBlockMeta&(irs::SegmentMeta&)>;

ColumnBlockMeta& FirstPart(irs::SegmentMeta& meta) {
  return meta.columns.front().data.front();
}

class DamagedPartsTest : public TestBase {
 protected:
  template<typename Read>
  static bool Refused(const tests::IndexDir& dir, const Choose& part,
                      const Damage& damage, irs::field_id field, Read&& read) {
    const auto damaged = irs::FileName(kDamaged, irs::kColFile);
    if (dir.Has(damaged)) {
      dir.Remove(damaged);
    }
    const auto bytes = dir.ReadWhole(irs::FileName(kSeg, irs::kColFile));
    auto out = dir.Create(damaged);
    out->WriteData(bytes.data(), bytes.size());
    out->Close();
    auto meta = dir.ReadMeta(kSeg);
    damage.make(part(meta));
    dir.Seal(kDamaged, meta);
    try {
      irs::SegmentReader r = tests::OpenColReader(dir, kDamaged);
      read(r, *r.Column(field));
      return false;
    } catch (const irs::SqlException& e) {
      EXPECT_EQ(ERRCODE_INDEX_CORRUPTED, e.Code()) << e.what();
      return true;
    }
  }

  static bool ReadsAreRefused(const tests::IndexDir& dir, const Choose& part,
                              const Damage& damage, irs::field_id field,
                              const std::vector<Value>& rows) {
    const auto expect = [&](const duckdb::Vector& out, duckdb::idx_t at,
                            uint64_t row) {
      const auto got = out.GetValue(at);
      ASSERT_TRUE(Value::NotDistinctFrom(got, rows[row]))
        << "row " << row << ": " << got.ToString()
        << " != " << rows[row].ToString();
    };
    const bool scan = Refused(
      dir, part, damage, field,
      [&](irs::SegmentReader& r, const irs::ColumnReader& col) {
        auto state = col.InitScan(r.Ctx());
        const auto count = std::min<uint64_t>(col.RowCount(), rows.size());
        for (uint64_t pos = 0; pos < count; pos += STANDARD_VECTOR_SIZE) {
          const auto take =
            std::min<uint64_t>(count - pos, STANDARD_VECTOR_SIZE);
          duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
          col.Scan(state, out, take);
          for (duckdb::idx_t k = 0; k < take; k += 3) {
            ASSERT_NO_FATAL_FAILURE(expect(out, k, pos + k));
          }
        }
      });
    if (::testing::Test::HasFatalFailure() || rows.front().type().IsNested()) {
      return scan;
    }
    const bool points = Refused(
      dir, part, damage, field,
      [&](irs::SegmentReader& r, const irs::ColumnReader& col) {
        irs::ColumnReader::PointReader reader{r, col};
        const auto count = std::min<uint64_t>(col.RowCount(), rows.size());
        for (const uint64_t row : {uint64_t{0}, count / 2, count - 1}) {
          duckdb::Vector out{col.Type(), 1};
          reader.FetchRow(row, out, 0);
          ASSERT_NO_FATAL_FAILURE(expect(out, 0, row));
        }
      });
    EXPECT_EQ(scan, points);
    if (::testing::Test::HasFatalFailure()) {
      return scan;
    }
    const auto filter = tests::NullChecked(false);
    const bool filtered =
      Refused(dir, part, damage, field,
              [&](irs::SegmentReader& r, const irs::ColumnReader& col) {
                const auto filter_state = filter.State();
                auto state = col.InitScan(r.Ctx());
                const auto count = std::min<uint64_t>(
                  {col.RowCount(), rows.size(), STANDARD_VECTOR_SIZE});
                duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
                for (duckdb::idx_t i = 0; i != count; ++i) {
                  sel.set_index(i, i);
                }
                duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
                const auto kept =
                  col.GatherFilter(state, 0, count, sel, count, *filter_state,
                                   irs::NullCheckKind::None, out);
                for (duckdb::idx_t i = 0; i != kept; ++i) {
                  ASSERT_NO_FATAL_FAILURE(
                    expect(out, sel.get_index(i), sel.get_index(i)));
                }
              });
    EXPECT_EQ(scan, filtered);
    return scan;
  }

  static void Write(const tests::IndexDir& dir, const LogicalType& type,
                    const std::vector<Value>& rows,
                    irs::Compression compression) {
    std::vector<Value> after;
    for (uint64_t row = 0; row != rows.size(); ++row) {
      after.push_back(Value::BIGINT(static_cast<int64_t>(Mix(row + 77))));
    }
    const auto rows_per_group = static_cast<uint32_t>(rows.size());
    irs::ColWriter w{dir.Tracker(kSeg)};
    AppendRows(w.OpenColumn(kField, type,
                            {.row_group_size = rows_per_group,
                             .compression = compression}),
               type, rows);
    AppendRows(w.OpenColumn(kAfter, LogicalType::BIGINT,
                            {.row_group_size = rows_per_group,
                             .compression = irs::Compression::None}),
               LogicalType::BIGINT, after);
    w.Commit(0);
    dir.Seal(kSeg, *w.TakeReader());
  }

  static void CheckSizes(const tests::IndexDir& dir,
                         const std::vector<Value>& rows) {
    for (const auto& damage : DamagesOf("bytes", &ColumnBlockMeta::byte_size)) {
      SCOPED_TRACE(damage.name);
      EXPECT_TRUE(ReadsAreRefused(dir, FirstPart, damage, kField, rows));
      if (HasFatalFailure()) {
        return;
      }
    }
  }

  static void CheckCounts(const tests::IndexDir& dir,
                          const std::vector<Value>& rows) {
    for (const auto& damage :
         DamagesOf("rows", &ColumnBlockMeta::tuple_count)) {
      SCOPED_TRACE(damage.name);
      Refused(dir, FirstPart, damage, kField,
              [&](irs::SegmentReader& r, const irs::ColumnReader& col) {
                duckdb::Vector out{col.Type(), 1};
                irs::ColumnReader::PointReader reader{r, col};
                reader.FetchRow(0, out, 0);
                EXPECT_TRUE(Value::NotDistinctFrom(out.GetValue(0), rows[0]))
                  << out.GetValue(0).ToString();
              });
    }
  }

  template<void (*CheckPart)(const tests::IndexDir&, const std::vector<Value>&)>
  static void Check(const Case& c) {
    SCOPED_TRACE(c.name);
    auto shortened = c;
    shortened.rows = std::min<uint64_t>(c.rows, 4096);
    const auto rows = ExpectedRows(shortened);
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(magic_enum::enum_name(compression));
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      ASSERT_NO_FATAL_FAILURE(Write(dir, c.type, rows, compression));
      auto meta = dir.ReadMeta(kSeg);
      const auto& part = FirstPart(meta);
      ASSERT_EQ(rows.size(), part.tuple_count);
      if (part.codec->kind == Kind::Constant) {
        continue;
      }
      SCOPED_TRACE(magic_enum::enum_name(part.codec->kind));
      ASSERT_NO_FATAL_FAILURE(CheckPart(dir, rows));
    }
  }
};

TEST_F(DamagedPartsTest, IntegersOfTheWrongSizeAreRefused) {
  IntegerCases(Check<CheckSizes>);
}

TEST_F(DamagedPartsTest, FloatsOfTheWrongSizeAreRefused) {
  FloatCases(Check<CheckSizes>);
}

TEST_F(DamagedPartsTest, BooleansOfTheWrongSizeAreRefused) {
  BooleanCases(Check<CheckSizes>);
}

TEST_F(DamagedPartsTest, TextsOfTheWrongSizeAreRefused) {
  TextCases(Check<CheckSizes>);
  ShapedTextCases(Check<CheckSizes>);
}

TEST_F(DamagedPartsTest, DatesDecimalsAndIdsOfTheWrongSizeAreRefused) {
  OtherTypeCases(Check<CheckSizes>);
}

TEST_F(DamagedPartsTest, IntegersUnderAWrongRowCountAreRefusedOrRight) {
  IntegerCases(Check<CheckCounts>);
}

TEST_F(DamagedPartsTest, FloatsUnderAWrongRowCountAreRefusedOrRight) {
  FloatCases(Check<CheckCounts>);
}

TEST_F(DamagedPartsTest, BooleansUnderAWrongRowCountAreRefusedOrRight) {
  BooleanCases(Check<CheckCounts>);
}

TEST_F(DamagedPartsTest, TextsUnderAWrongRowCountAreRefusedOrRight) {
  TextCases(Check<CheckCounts>);
  ShapedTextCases(Check<CheckCounts>);
}

TEST_F(DamagedPartsTest,
       DatesDecimalsAndIdsUnderAWrongRowCountAreRefusedOrRight) {
  OtherTypeCases(Check<CheckCounts>);
}

TEST_F(DamagedPartsTest, NullsOfNestedColumnsOfTheWrongSizeAreRefused) {
  const auto type = LogicalType::STRUCT({{"a", LogicalType::BIGINT}});
  const std::vector<std::pair<std::string, std::function<bool(uint64_t)>>>
    shapes{
      {"periodic", Periodic},
      {"runs", NullRuns},
      {"rare", Rare},
      {"irregular", [](uint64_t g) { return Mix(g) % 2 == 0; }},
  };
  for (const auto& [name, valid] : shapes) {
    SCOPED_TRACE(name);
    std::vector<Value> rows;
    for (uint64_t g = 0; g != 4096; ++g) {
      rows.push_back(
        valid(g)
          ? Value::STRUCT(type, {Value::BIGINT(static_cast<int64_t>(g % 90))})
          : Value{type});
    }
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    ASSERT_NO_FATAL_FAILURE(Write(dir, type, rows, irs::Compression::Default));
    const Choose nulls = [](irs::SegmentMeta& meta) -> ColumnBlockMeta& {
      return meta.columns.front().validity.front();
    };
    auto meta = dir.ReadMeta(kSeg);
    ASSERT_EQ(Kind::Nulls, nulls(meta).codec->kind);
    for (const auto& damage : DamagesOf("bytes", &ColumnBlockMeta::byte_size)) {
      SCOPED_TRACE(damage.name);
      EXPECT_TRUE(ReadsAreRefused(dir, nulls, damage, kField, rows));
    }
  }
}

TEST_F(DamagedPartsTest, PartsOfListsOfTheWrongSizeAreRefused) {
  const auto type = LogicalType::LIST(LogicalType::VARCHAR);
  std::vector<Value> rows;
  for (uint64_t g = 0; g != 4096; ++g) {
    std::vector<Value> elements;
    for (uint64_t i = 0; i != Mix(g) % 5; ++i) {
      elements.emplace_back(absl::StrCat("element ", Mix(g + i) % 9000));
    }
    rows.push_back(Value::LIST(LogicalType::VARCHAR, std::move(elements)));
  }
  const std::vector<std::pair<std::string, Choose>> parts{
    {"codes", FirstPart},
    {"elements",
     [](irs::SegmentMeta& meta) -> ColumnBlockMeta& {
       return meta.columns.front().children[0].data.front();
     }},
    {"ends",
     [](irs::SegmentMeta& meta) -> ColumnBlockMeta& {
       return meta.columns.front().children[1].data.front();
     }},
  };
  for (const auto compression : kCompressions) {
    SCOPED_TRACE(magic_enum::enum_name(compression));
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    ASSERT_NO_FATAL_FAILURE(Write(dir, type, rows, compression));
    for (const auto& [name, part] : parts) {
      SCOPED_TRACE(name);
      auto meta = dir.ReadMeta(kSeg);
      ASSERT_NE(Kind::Constant, part(meta).codec->kind);
      for (const auto& damage :
           DamagesOf("bytes", &ColumnBlockMeta::byte_size)) {
        SCOPED_TRACE(damage.name);
        EXPECT_TRUE(ReadsAreRefused(dir, part, damage, kField, rows));
      }
    }
  }
}

struct Related {
  std::string name;
  LogicalType type;
  std::function<Value(uint64_t)> follows;
};

void WriteRelated(const tests::IndexDir& dir, const LogicalType& type,
                  const std::vector<Value>& source,
                  const LogicalType& follower_type,
                  const std::vector<Value>& follower) {
  const irs::ColumnWriterOptions options{
    .row_group_size = static_cast<uint32_t>(source.size()),
    .compression = irs::Compression::Compact,
  };
  irs::ColWriter w{dir.Tracker(kSeg)};
  auto& first = w.OpenColumn(kField, type, options);
  auto& second = w.OpenColumn(kAfter, follower_type, options);
  AppendRows(first, type, source);
  AppendRows(second, follower_type, follower);
  w.Commit(0);
  dir.Seal(kSeg, *w.TakeReader());
}

TEST_F(DamagedPartsTest, PartsThatFollowAnotherAreRefusedWhenEitherIsDamaged) {
  constexpr uint64_t kGroup = 10240;
  const auto user = [](uint64_t row) { return Mix(row) % 700; };
  const auto key = [&](uint64_t row) {
    return Value::BIGINT(static_cast<int64_t>(Mix(user(row)) >> 1));
  };
  const std::vector<Related> followers{
    {"numbers", LogicalType::BIGINT,
     [&](uint64_t row) {
       return Value::BIGINT(static_cast<int64_t>(Mix(user(row) + 1) >> 1));
     }},
    {"texts", LogicalType::VARCHAR,
     [&](uint64_t row) {
       return Value{absl::StrCat("customer ", Mix(user(row) + 2))};
     }},
    {"numbers with exceptions", LogicalType::BIGINT,
     [&](uint64_t row) {
       return Value::BIGINT(
         static_cast<int64_t>(row % 90 == 7 ? row : Mix(user(row) + 1) >> 1));
     }},
    {"the same numbers", LogicalType::BIGINT, key},
  };
  std::vector<Value> source;
  for (uint64_t row = 0; row != kGroup; ++row) {
    source.push_back(key(row));
  }
  const Choose dependent = [](irs::SegmentMeta& meta) -> ColumnBlockMeta& {
    return meta.columns.back().data.front();
  };
  for (const auto& follower : followers) {
    SCOPED_TRACE(follower.name);
    std::vector<Value> rows;
    for (uint64_t row = 0; row != kGroup; ++row) {
      rows.push_back(follower.follows(row));
    }
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    ASSERT_NO_FATAL_FAILURE(
      WriteRelated(dir, LogicalType::BIGINT, source, follower.type, rows));
    auto meta = dir.ReadMeta(kSeg);
    const auto field = dependent(meta).source_size != 0 ? kAfter : kField;
    const auto& expected = field == kAfter ? rows : source;
    const Choose part = field == kAfter ? dependent : Choose{FirstPart};
    ASSERT_NE(0, part(meta).source_size);
    for (const auto& damage :
         DamagesOf("source", &ColumnBlockMeta::source_size)) {
      SCOPED_TRACE(damage.name);
      ReadsAreRefused(dir, part, damage, field, expected);
      if (HasFatalFailure()) {
        break;
      }
    }
    if (part(meta).byte_size == 1) {
      continue;
    }
    for (const auto& damage : DamagesOf("bytes", &ColumnBlockMeta::byte_size)) {
      SCOPED_TRACE(damage.name);
      EXPECT_TRUE(ReadsAreRefused(dir, part, damage, field, expected));
      if (HasFatalFailure()) {
        break;
      }
    }
  }
}

TEST_F(DamagedPartsTest, PoolsOfPiecesOfTheWrongSizeAreRefused) {
  std::vector<Value> rows;
  for (uint64_t g = 0; g != 8192; ++g) {
    rows.emplace_back(
      absl::StrCat("https://example.org/", Mix(g) % 977, "/item/", Mix(g)));
  }
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  ASSERT_NO_FATAL_FAILURE(
    Write(dir, LogicalType::VARCHAR, rows, irs::Compression::Default));
  auto meta = dir.ReadMeta(kSeg);
  ASSERT_NE(0, FirstPart(meta).shared_size);
  for (const auto& damage : DamagesOf("pool", &ColumnBlockMeta::shared_size)) {
    SCOPED_TRACE(damage.name);
    ReadsAreRefused(dir, FirstPart, damage, kField, rows);
    if (HasFatalFailure()) {
      return;
    }
  }
}

TEST_F(DamagedPartsTest, LengthsOfTextsOfTheWrongSizeAreRefusedOrRight) {
  std::vector<Value> rows;
  std::vector<Value> lengths;
  for (uint64_t g = 0; g != 8192; ++g) {
    const auto text =
      absl::StrCat("https://example.org/", Mix(g) % 977, "/item/", Mix(g));
    rows.emplace_back(text);
    lengths.push_back(Value::BIGINT(static_cast<int64_t>(text.size())));
  }
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  ASSERT_NO_FATAL_FAILURE(
    Write(dir, LogicalType::VARCHAR, rows, irs::Compression::Default));
  auto damages = DamagesOf("bytes", &ColumnBlockMeta::byte_size);
  for (auto& damage : DamagesOf("front", &ColumnBlockMeta::front_size)) {
    damages.push_back(std::move(damage));
  }
  for (const auto& damage : damages) {
    SCOPED_TRACE(damage.name);
    Refused(dir, FirstPart, damage, kField,
            [&](irs::SegmentReader& r, const irs::ColumnReader& col) {
              auto state = col.InitScan(r.Ctx());
              state.column = irs::ScanColumn{irs::ColumnOutput::ByteLength};
              for (uint64_t pos = 0; pos != rows.size();
                   pos += STANDARD_VECTOR_SIZE) {
                duckdb::Vector out{LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
                col.Scan(state, out, STANDARD_VECTOR_SIZE);
                for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; k += 3) {
                  ASSERT_EQ(lengths[pos + k], out.GetValue(k)) << pos + k;
                }
              }
            });
  }
}

}  // namespace
