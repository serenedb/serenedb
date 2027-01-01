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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/meta/enum_name.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/string.hpp"
#include "tests/iresearch/formats/column/column_filter.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/formats/column/text_values.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::text;
using irs::codecs::Kind;

using Entry = std::shared_ptr<duckdb::DictionaryEntry>;

class DictionaryTest : public TestBase {
 protected:
  struct Opened {
    explicit Opened(const tests::IndexDir& dir)
      : reader{tests::OpenColReader(dir, kSeg)},
        column{*reader.Column(kField)} {}

    irs::SegmentReader reader;
    const irs::ColumnReader& column;
  };

  template<typename Visit>
  static void ForEachVector(const irs::ColumnReader& column,
                            irs::ColumnReader::ScanState& state,
                            Visit&& visit) {
    const auto rows = column.RowCount();
    for (uint64_t pos = 0; pos < rows; pos += STANDARD_VECTOR_SIZE) {
      const auto take =
        std::min<duckdb::idx_t>(rows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector out{column.Type(), STANDARD_VECTOR_SIZE};
      ASSERT_EQ(take, column.Scan(state, out, take));
      visit(out, pos, take);
      if (HasFatalFailure()) {
        return;
      }
    }
  }

  static void ExpectText(const duckdb::Vector& out, duckdb::idx_t at,
                         uint64_t row, const Value& value) {
    const auto want = value(row);
    const auto got = out.GetValue(at);
    ASSERT_EQ(!want, got.IsNull()) << "row " << row;
    if (want) {
      ASSERT_EQ(*want, duckdb::StringValue::Get(got)) << "row " << row;
    }
  }

  static std::vector<Entry> ScanEntries(const irs::ColumnReader& column,
                                        std::shared_ptr<irs::ReadContext> ctx,
                                        const Value& value) {
    std::vector<Entry> entries;
    auto state = column.InitScan(std::move(ctx));
    ForEachVector(
      column, state,
      [&](const duckdb::Vector& out, uint64_t pos, duckdb::idx_t count) {
        for (duckdb::idx_t k = 0; k < count; k += 61) {
          ASSERT_NO_FATAL_FAILURE(ExpectText(out, k, pos + k, value));
        }
        if (count != STANDARD_VECTOR_SIZE) {
          return;
        }
        ASSERT_EQ(duckdb::VectorType::DICTIONARY_VECTOR, out.GetVectorType())
          << "row " << pos;
        const auto& entry = duckdb::DictionaryVector::Entry(out);
        if (entries.empty() || entries.back() != entry) {
          entries.push_back(entry);
        }
      });
    return entries;
  }

  static std::vector<Entry> ScanEntries(const Opened& opened,
                                        const Value& value) {
    return ScanEntries(
      opened.column, std::make_shared<irs::ReadContext>(opened.reader), value);
  }
};

const Value kStatus = [](uint64_t g) -> std::optional<std::string> {
  if (g % 9 == 0) {
    return std::nullopt;
  }
  return absl::StrCat("a status longer than twelve bytes ", g % 37);
};

TEST_F(DictionaryTest, EveryVectorRefersToTheDictionaryOfItsRowGroup) {
  constexpr uint32_t kRowGroup = 2 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 3 * kRowGroup;
  for (const auto compression : tests::kCompressions) {
    SCOPED_TRACE(magic_enum::enum_name(compression.kind));
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    Write(dir, kRows, kRowGroup, kStatus, compression);
    const Opened opened{dir};
    ASSERT_EQ(3, opened.column.DataBlocks().size());
    const auto entries = ScanEntries(opened, kStatus);
    EXPECT_EQ(3, entries.size());
    for (const auto& entry : entries) {
      EXPECT_EQ(38, entry->data.size());
    }
  }
}

TEST_F(DictionaryTest, EntriesAreInOrderAndHoldANullOnlyIfTheRowsDo) {
  constexpr uint32_t kRows = 6 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kDistinct = 300;
  for (const bool nulls : {false, true}) {
    const Value value = [&](uint64_t g) -> std::optional<std::string> {
      if (nulls && g % 13 == 0) {
        return std::nullopt;
      }
      return absl::StrCat("tenant-", (g * 7919) % kDistinct, "/item");
    };
    std::vector<std::string> sorted;
    for (uint64_t k = 0; k != kDistinct; ++k) {
      sorted.push_back(absl::StrCat("tenant-", k, "/item"));
    }
    absl::c_sort(sorted);
    for (const auto compression : tests::kCompressions) {
      SCOPED_TRACE(absl::StrCat(magic_enum::enum_name(compression.kind),
                                nulls ? " with nulls" : " without nulls"));
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      Write(dir, kRows, kRows, value, compression);
      const Opened opened{dir};
      for (int scan = 0; scan != 3; ++scan) {
        SCOPED_TRACE(scan);
        const auto entries = ScanEntries(opened, value);
        ASSERT_EQ(1, entries.size());
        const auto& data = entries.front()->data;
        ASSERT_EQ(kDistinct + 1, data.size());
        EXPECT_EQ(nulls, duckdb::FlatVector::Validity(data).CanHaveNull());
        EXPECT_EQ(nulls, data.GetValue(0).IsNull());
        for (uint64_t k = 0; k != kDistinct; ++k) {
          ASSERT_EQ(sorted[k], data.GetValue(k + 1).ToString()) << k;
        }
      }
    }
  }
}

TEST_F(DictionaryTest, RowsInAnyOrderComeOnceAndByEntry) {
  using Text = std::optional<std::string>;
  constexpr uint32_t kRowGroup = 5 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 2 * kRowGroup + 3 * STANDARD_VECTOR_SIZE + 700;
  const std::vector<std::pair<std::string_view, Value>> shapes{
    {"few values and nulls", kStatus},
    {"few values",
     [](uint64_t g) -> Text { return absl::StrCat("state ", g * 7 % 11); }},
    {"many values and nulls",
     [](uint64_t g) -> Text {
       return g % 5 == 1 ? Text{} : absl::StrCat("key ", g * 7919 % 5003);
     }},
    {"nulls and then values",
     [](uint64_t g) -> Text {
       return g % kRowGroup < 3000 ? Text{} : absl::StrCat("late ", g % 700);
     }},
    {"empty or not",
     [](uint64_t g) -> Text {
       return g % 3 == 0 ? std::string{} : absl::StrCat("phrase ", g % 1200);
     }},
  };
  const auto text_of = [](const duckdb::Vector& vector, duckdb::idx_t at) {
    const auto got = vector.GetValue(at);
    return got.IsNull() ? Text{} : Text{duckdb::StringValue::Get(got)};
  };
  struct Tested {
    std::string_view name;
    tests::ColumnFilter filter;
    std::function<bool(const Text&)> keeps;
  };
  using duckdb::ExpressionType;
  std::vector<Tested> filters;
  filters.push_back({"every row", {}, [](const Text&) { return true; }});
  filters.push_back(
    {"not empty",
     tests::Compared(ExpressionType::COMPARE_NOTEQUAL, duckdb::Value{""}),
     [](const Text& text) { return text && !text->empty(); }});
  filters.push_back(
    {"one value",
     tests::Compared(ExpressionType::COMPARE_EQUAL, duckdb::Value{"state 3"}),
     [](const Text& text) { return text == "state 3"; }});
  filters.push_back({"a range",
                     tests::Compared(ExpressionType::COMPARE_GREATERTHAN,
                                     duckdb::Value{"key 3"}),
                     [](const Text& text) { return text && *text > "key 3"; }});
  filters.push_back({"nulls", tests::NullChecked(true),
                     [](const Text& text) { return !text; }});
  filters.push_back({"values", tests::NullChecked(false),
                     [](const Text& text) { return text.has_value(); }});
  for (const auto& [name, value] : shapes) {
    for (const auto compression : tests::kCompressions) {
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      Write(dir, kRows, kRowGroup, value, compression);
      const Opened opened{dir};
      const auto& column = opened.column;
      for (const auto& [tested, filter, keeps] : filters) {
        std::map<Text, size_t> expected;
        for (uint64_t row = 0; row != kRows; ++row) {
          if (const auto text = value(row); keeps(text)) {
            ++expected[text];
          }
        }
        for (const duckdb::idx_t window :
             {duckdb::idx_t{STANDARD_VECTOR_SIZE}, duckdb::idx_t{1000}}) {
          SCOPED_TRACE(absl::StrCat(name, ", ",
                                    magic_enum::enum_name(compression.kind), ", ",
                                    tested, ", ", window, " rows at once"));
          std::map<Text, size_t> found;
          std::vector<std::vector<Text>> groups(3);
          auto state =
            column.InitScan(std::make_shared<irs::ReadContext>(opened.reader));
          state.st.use = irs::RowUse::AnyOrder;
          for (uint64_t pos = 0; pos < kRows; pos += window) {
            const auto take = std::min<duckdb::idx_t>(kRows - pos, window);
            duckdb::Vector out{column.Type(), STANDARD_VECTOR_SIZE};
            duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
            auto count = take;
            if (filter.executor) {
              const auto filter_state = filter.State();
              count =
                column.GatherFilter(state, pos, take, sel, take, *filter_state,
                                    irs::NullCheckKind::None, out);
            } else {
              ASSERT_EQ(take, column.Scan(state, out, take));
            }
            for (duckdb::idx_t i = 0; i != count; ++i) {
              const auto at = count == take ? i : sel.get_index(i);
              auto text = text_of(out, at);
              ++found[text];
              auto& group = groups[(pos + at) / kRowGroup];
              if (group.empty() || group.back() != text) {
                group.push_back(std::move(text));
              }
            }
          }
          ASSERT_EQ(expected, found);
          for (auto& group : groups) {
            const auto runs = group.size();
            absl::c_sort(group);
            group.erase(std::unique(group.begin(), group.end()), group.end());
            if (group.size() >= 1024 && group.size() * 8 < kRowGroup) {
              ASSERT_EQ(group.size(), runs);
            }
          }
        }
      }
      for (const auto& [tested, filter, keeps] : filters) {
        SCOPED_TRACE(absl::StrCat(name, ", ",
                                  magic_enum::enum_name(compression.kind), ", ",
                                  tested, ", each value once"));
        auto state =
          column.InitScan(std::make_shared<irs::ReadContext>(opened.reader));
        state.st.use = irs::RowUse::EachOnce;
        for (uint64_t first = 0; first < kRows; first += kRowGroup) {
          const uint64_t end = std::min<uint64_t>(first + kRowGroup, kRows);
          std::map<Text, size_t> expected;
          for (uint64_t row = first; row != end; ++row) {
            if (auto text = value(row); keeps(text)) {
              expected.try_emplace(std::move(text), 1);
            }
          }
          const auto live = column.RowsOnce(state, first);
          ASSERT_EQ(end, live.block_end);
          if (live.end == end) {
            ASSERT_EQ("many values and nulls", name);
            break;
          }
          std::map<Text, size_t> found;
          for (uint64_t pos = first; pos < live.end;
               pos += STANDARD_VECTOR_SIZE) {
            const auto take =
              std::min<duckdb::idx_t>(live.end - pos, STANDARD_VECTOR_SIZE);
            duckdb::Vector out{column.Type(), STANDARD_VECTOR_SIZE};
            duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
            auto count = take;
            if (filter.executor) {
              const auto filter_state = filter.State();
              count =
                column.GatherFilter(state, pos, take, sel, take, *filter_state,
                                    irs::NullCheckKind::None, out);
            } else {
              ASSERT_EQ(take, column.Scan(state, out, take));
            }
            for (duckdb::idx_t i = 0; i != count; ++i) {
              ++found[text_of(out, count == take ? i : sel.get_index(i))];
            }
          }
          ASSERT_EQ(expected, found) << "row group at " << first;
        }
      }
      std::map<Text, size_t> expected;
      for (uint64_t row = 0; row != kRows; ++row) {
        ++expected[value(row)];
      }
      std::map<Text, size_t> found;
      for (const duckdb::idx_t part : {0, 1, 2}) {
        auto state =
          column.InitScan(std::make_shared<irs::ReadContext>(opened.reader));
        state.st.use = irs::RowUse::AnyOrder;
        for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
          const auto take =
            std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
          duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
          duckdb::idx_t count = 0;
          for (duckdb::idx_t i = part; i < take; i += 3) {
            sel.set_index(count++, i);
          }
          duckdb::Vector out{column.Type(), STANDARD_VECTOR_SIZE};
          column.GatherDense(state, pos, sel, count, take, out);
          for (duckdb::idx_t i = 0; i != count; ++i) {
            ++found[text_of(out, i)];
          }
        }
      }
      ASSERT_EQ(expected, found) << name;
    }
  }
}

TEST_F(DictionaryTest, VectorsOfADictionaryKeepNoScanAlive) {
  constexpr uint32_t kRows = 10 * STANDARD_VECTOR_SIZE;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, kRows, kRows, kStatus);
  const Opened opened{dir};
  for (int scan = 0; scan != 3; ++scan) {
    SCOPED_TRACE(scan);
    auto ctx = std::make_shared<irs::ReadContext>(opened.reader);
    const std::weak_ptr<irs::ReadContext> scanned = ctx;
    const auto entries = ScanEntries(opened.column, std::move(ctx), kStatus);
    EXPECT_TRUE(scanned.expired());
    ASSERT_EQ(1, entries.size());
    const auto& heap = entries.front()->data.GetBufferRef()->GetAuxiliaryData();
    ASSERT_NE(nullptr, heap);
    EXPECT_TRUE(duckdb::ImmutableStrings::Certified(*heap));
  }
}

TEST_F(DictionaryTest, TheSecondScanKeepsItsDictionariesForLaterOnes) {
  constexpr uint64_t kRows = 20000;
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&cache, limit = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(limit);
  };
  for (const bool has_room : {true, false}) {
    SCOPED_TRACE(has_room ? "room" : "no room");
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    Write(dir, kRows, 8192, kStatus);
    const Opened opened{dir};
    cache.SetMaxMemory(has_room ? room : cache.GetCurrentMemory());
    const auto first = ScanEntries(opened, kStatus);
    const auto second = ScanEntries(opened, kStatus);
    const auto third = ScanEntries(opened, kStatus);
    ASSERT_EQ(3, first.size());
    ASSERT_EQ(3, second.size());
    ASSERT_EQ(3, third.size());
    for (size_t group = 0; group != 3; ++group) {
      EXPECT_NE(first[group], second[group]);
      EXPECT_EQ(has_room, second[group] == third[group]);
    }
    cache.SetMaxMemory(room);
  }
}

TEST_F(DictionaryTest, TwoScansOfOneQueryCountAsOne) {
  constexpr uint64_t kRows = 5000;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, kRows, 8192, kStatus);
  const Opened opened{dir};
  const auto query = [&] {
    auto ctx = std::make_shared<irs::ReadContext>(opened.reader);
    ctx->PairScans(kField);
    auto filtered = ScanEntries(opened.column, ctx, kStatus);
    auto projected = ScanEntries(opened.column, ctx, kStatus);
    return std::pair{filtered.front(), projected.front()};
  };
  const auto [first, second] = query();
  EXPECT_NE(first, second);
  const auto [third, fourth] = query();
  EXPECT_NE(first, third);
  EXPECT_NE(second, third);
  EXPECT_EQ(third, fourth);
}

TEST_F(DictionaryTest, SelectionsAndFiltersReadTheKeptDictionary) {
  constexpr uint32_t kRows = 8 * STANDARD_VECTOR_SIZE;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 17 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("a key longer than twelve bytes ", (g * 7919) % 5000);
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, kRows, kRows, value);
  const Opened opened{dir};
  ASSERT_TRUE(EveryBlockIsADictionary(opened.reader, opened.column));
  ScanEntries(opened, value);
  const auto kept = ScanEntries(opened, value).front();
  const auto differs =
    tests::Compared(duckdb::ExpressionType::COMPARE_NOTEQUAL,
                    duckdb::Value{"a key longer than twelve bytes 17"});
  const auto filter = differs.State();
  irs::ReadContext ctx{opened.reader};
  auto gathered = opened.column.InitScan(ctx);
  auto filtered = opened.column.InitScan(ctx);
  for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
    SCOPED_TRACE(anchor);
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    duckdb::idx_t hits = 0;
    for (duckdb::idx_t i = 3; i < STANDARD_VECTOR_SIZE; i += 50) {
      sel.set_index(hits++, i);
    }
    duckdb::Vector out{opened.column.Type(), STANDARD_VECTOR_SIZE};
    opened.column.GatherDense(gathered, anchor, sel, hits, STANDARD_VECTOR_SIZE,
                              out);
    for (duckdb::idx_t i = 0; i != hits; ++i) {
      ASSERT_NO_FATAL_FAILURE(
        ExpectText(out, i, anchor + sel.get_index(i), value));
    }
    duckdb::Vector passed{opened.column.Type(), STANDARD_VECTOR_SIZE};
    const auto count = opened.column.GatherFilter(
      filtered, anchor, STANDARD_VECTOR_SIZE, sel, hits, *filter,
      irs::NullCheckKind::None, passed);
    for (duckdb::idx_t i = 0; i != count; ++i) {
      ASSERT_NO_FATAL_FAILURE(
        ExpectText(passed, sel.get_index(i), anchor + sel.get_index(i), value));
    }
    if (anchor == 0) {
      continue;
    }
    for (const auto* vector : {&out, &passed}) {
      ASSERT_EQ(duckdb::VectorType::DICTIONARY_VECTOR, vector->GetVectorType());
      EXPECT_EQ(kept, duckdb::DictionaryVector::Entry(*vector));
    }
  }
}

TEST_F(DictionaryTest, DictionariesDecodedInPartsAreKeptOnceWhole) {
  constexpr uint32_t kRows = 8000;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, kRows, kRows, kStatus);
  const Opened opened{dir};
  const auto scan = [&](std::vector<duckdb::Vector>& held) {
    irs::ReadContext ctx{opened.reader};
    auto state = opened.column.InitScan(ctx);
    for (uint64_t pos = 0; pos < kRows;) {
      const auto take = std::min<uint64_t>(kRows - pos, 700);
      auto& out = held.emplace_back(opened.column.Type(), STANDARD_VECTOR_SIZE);
      opened.column.ScanCount(state, out, take, 0);
      for (duckdb::idx_t k = 0; k != take; ++k) {
        ASSERT_NO_FATAL_FAILURE(ExpectText(out, k, pos + k, kStatus));
      }
      pos += take;
    }
  };
  std::vector<duckdb::Vector> held;
  held.reserve(64);
  std::vector<const char*> texts;
  for (int i = 0; i != 3; ++i) {
    const auto first = held.size();
    ASSERT_NO_FATAL_FAILURE(scan(held));
    texts.push_back(
      duckdb::FlatVector::GetData<duckdb::string_t>(held[first])[1].GetData());
  }
  EXPECT_NE(texts[0], texts[1]);
  EXPECT_EQ(texts[1], texts[2]);
}

TEST_F(DictionaryTest, MergesKeepDictionariesInACacheOfTheirOwn) {
  constexpr uint64_t kRows = 20000;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, kRows, 8192, kStatus);
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto& queries = irs::Runtime::Get().Objects();
  const Opened opened{dir};
  const auto before = cache.GetCurrentMemory();
  const auto entries_before = cache.GetEntryCount(queries);
  {
    const duckdb::GlobalObjectCache::Scope merge;
    const auto scan = [&] {
      return ScanEntries(opened.column,
                         irs::MergeReadContext(opened.reader, &merge), kStatus);
    };
    scan();
    const auto second = scan();
    EXPECT_EQ(second, scan());
    EXPECT_LE(3, cache.GetEntryCount(duckdb::GlobalObjectCache::Handle{merge}));
    EXPECT_EQ(entries_before, cache.GetEntryCount(queries));
    EXPECT_GT(cache.GetCurrentMemory(), before);
    EXPECT_NE(second, ScanEntries(opened, kStatus));
  }
  cache.EvictToReduceMemory(size_t{1} << 40);
  EXPECT_LE(cache.GetCurrentMemory(), before);
}

TEST_F(DictionaryTest, MergesKeepDictionariesAfterQueriesFilledTheCache) {
  static constexpr duckdb::idx_t kFillerBytes = 1024;
  struct Filler final : duckdb::ObjectCacheEntry {
    duckdb::idx_t GetEstimatedCacheMemory() const final { return kFillerBytes; }
  };
  constexpr uint64_t kRows = 20000;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, kRows, 8192, kStatus);
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, limit = cache.ExplicitMaxMemory()] {
    cache.EvictToReduceMemory(cache.GetMaxMemory());
    cache.SetMaxMemory(limit);
  };
  cache.SetMaxMemory(duckdb::idx_t{4} << 20);
  const auto& queries = irs::Runtime::Get().Objects();
  for (size_t i = 0;
       cache.GetCurrentMemory() + kFillerBytes <= cache.GetMaxMemory(); ++i) {
    cache.Put(queries, absl::StrCat("filler", i), std::make_shared<Filler>());
  }
  const auto filled = cache.GetEntryCount(queries);
  const Opened opened{dir};
  const duckdb::GlobalObjectCache::Scope merge;
  const auto scan = [&] {
    return ScanEntries(opened.column,
                       irs::MergeReadContext(opened.reader, &merge), kStatus);
  };
  scan();
  const auto second = scan();
  EXPECT_EQ(second, scan());
  EXPECT_LT(cache.GetEntryCount(queries), filled);
  EXPECT_GT(cache.GetEntryCount(queries), filled / 2);
  EXPECT_LE(cache.GetCurrentMemory(), cache.GetMaxMemory());
}

TEST_F(DictionaryTest, TextsOutliveTheirReader) {
  constexpr uint32_t kGroup = 4096;
  constexpr uint64_t kRows = 5 * kGroup + 100;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 11 == 0 && g / kGroup != 2) {
      return std::nullopt;
    }
    switch (g / kGroup) {
      case 0:
        return Pseudo(g % 301, 40 + g % 23);
      case 1:
        return Pseudo(g, 40 + g % 23);
      case 2:
        return "one text for the whole row group, longer than twelve bytes";
      case 3:
        return absl::StrCat("a few texts ", g % 5);
      default:
        return Pseudo(g % 40, 5000);
    }
  };
  for (const bool mapped : {false, true}) {
    for (const auto compression : tests::kCompressions) {
      SCOPED_TRACE(absl::StrCat(mapped ? "mapped " : "in memory ",
                                magic_enum::enum_name(compression.kind)));
      const auto path =
        test_dir() / std::string{magic_enum::enum_name(compression.kind)};
      if (mapped) {
        std::filesystem::create_directories(path);
      }
      tests::IndexDir dir{mapped ? path.string() : TestEnv::MemoryRoot()};
      Write(dir, kRows, kGroup, value, compression);
      struct Held {
        std::unique_ptr<duckdb::Vector> out;
        std::vector<std::pair<duckdb::idx_t, uint64_t>> rows;
      };
      std::deque<Held> held;
      const auto hold = [&]() -> Held& {
        auto& next = held.emplace_back();
        next.out = std::make_unique<duckdb::Vector>(
          duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE);
        return next;
      };
      {
        const Opened opened{dir};
        ASSERT_EQ(mapped, opened.reader.File()->IsMapped());
        const auto& column = opened.column;
        irs::ReadContext ctx{opened.reader};
        const auto filter = tests::NullChecked(false);
        const auto filter_state = filter.State();
        auto whole = column.InitScan(ctx);
        auto parts = column.InitScan(ctx);
        auto gathered = column.InitScan(ctx);
        auto filtered = column.InitScan(ctx);
        irs::ColumnReader::PointReader points{opened.reader, column};
        for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
          const auto take =
            std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
          auto& scan = hold();
          column.Scan(whole, *scan.out, take);
          auto& part = hold();
          column.ScanCount(parts, *part.out, take, 0);
          for (duckdb::idx_t k = 0; k != take; ++k) {
            scan.rows.emplace_back(k, pos + k);
            part.rows.emplace_back(k, pos + k);
          }
          duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
          duckdb::idx_t hits = 0;
          std::vector<irs::doc_id_t> docs;
          for (duckdb::idx_t k = 1; k < take; k += 7) {
            sel.set_index(hits++, k);
            docs.push_back(pos + k);
          }
          auto& gather = hold();
          column.GatherDense(gathered, pos, sel, hits, take, *gather.out);
          auto& point = hold();
          points.FetchRows(docs, *point.out, 0);
          for (duckdb::idx_t i = 0; i != hits; ++i) {
            gather.rows.emplace_back(i, pos + sel.get_index(i));
            point.rows.emplace_back(i, pos + sel.get_index(i));
          }
          auto& pass = hold();
          const auto kept =
            column.GatherFilter(filtered, pos, take, sel, hits, *filter_state,
                                irs::NullCheckKind::None, *pass.out);
          for (duckdb::idx_t i = 0; i != kept; ++i) {
            pass.rows.emplace_back(sel.get_index(i), pos + sel.get_index(i));
          }
          for (auto* read : {&scan, &part, &gather, &point, &pass}) {
            read->out->Flatten();
          }
        }
      }
      dir.Clear();
      tests::EvictEverything();
      duckdb::GlobalObjectCache::Get().EvictToReduceMemory(size_t{1} << 40);
      for (const auto& [out, rows] : held) {
        for (const auto& [at, row] : rows) {
          ASSERT_NO_FATAL_FAILURE(ExpectText(*out, at, row, value));
        }
      }
    }
  }
}

TEST_F(DictionaryTest, PointReadsAlternateBetweenRowGroupsOfEveryKind) {
  constexpr uint32_t kGroup = 1024;
  constexpr uint64_t kRows = 10 * kGroup;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    switch (g / kGroup % 5) {
      case 0:
        return absl::StrCat("a category of some length ", g % 90);
      case 1:
        return Pseudo(g, 30);
      case 2:
        return "the same text in all of these rows";
      case 3:
        return std::nullopt;
      default:
        return absl::StrCat("v", g % 3);
    }
  };
  for (const auto compression : tests::kCompressions) {
    SCOPED_TRACE(magic_enum::enum_name(compression.kind));
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    Write(dir, kRows, kGroup, value, compression);
    const Opened opened{dir};
    irs::ColumnReader::PointReader points{opened.reader, opened.column};
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
    for (uint64_t i = 0; i < kRows; i += 37) {
      for (const auto g : {i, kRows - 1 - i, (i * 7919) % kRows}) {
        duckdb::FlatVector::ValidityMutable(out).Reset();
        EXPECT_EQ(value(g).has_value(), points.FetchRow(g, out, 0));
        ASSERT_NO_FATAL_FAILURE(ExpectText(out, 0, g, value));
      }
    }
    std::vector<irs::doc_id_t> docs;
    for (uint64_t g = 5; g < kRows; g += 13) {
      docs.push_back(g);
    }
    duckdb::Vector batch{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    points.FetchRows(docs, batch, 0);
    for (size_t k = 0; k != docs.size(); ++k) {
      ASSERT_NO_FATAL_FAILURE(ExpectText(batch, k, docs[k], value));
    }
  }
}

TEST_F(DictionaryTest, GathersThatTurnDenserOrSparserMatchTheTexts) {
  constexpr uint64_t kRows = 40000;
  const Value distinct = [](uint64_t g) -> std::optional<std::string> {
    if (g % 97 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("https://example.org/catalog/", (g * 7919) % 100003,
                        "/item/", g, "/reviews");
  };
  const Value repeated = [&](uint64_t g) { return distinct(g % 3000 + 1); };
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&cache, limit = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(limit);
  };
  const std::vector<std::pair<std::string, std::function<uint64_t(uint64_t)>>>
    steps{
      {"every tenth", [](uint64_t) { return 10; }},
      {"sparse, then every row", [](uint64_t g) { return g < 3000 ? 10 : 1; }},
      {"sparse, then sparser",
       [](uint64_t g) { return g % 20000 < 5000 ? 10 : 53; }},
      {"a few in every row group", [](uint64_t) { return 2111; }},
      {"runs", [](uint64_t g) { return g % 16 < 4 ? 1 : 23; }},
  };
  for (const auto* value : {&distinct, &repeated}) {
    for (const bool has_room : {true, false}) {
      SCOPED_TRACE(absl::StrCat(value == &distinct ? "distinct" : "repeated",
                                has_room ? ", room" : ", no room"));
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      Write(dir, kRows, 8192, *value);
      const Opened opened{dir};
      cache.SetMaxMemory(has_room ? room : cache.GetCurrentMemory());
      for (const auto& [name, step] : steps) {
        SCOPED_TRACE(name);
        irs::ReadContext ctx{opened.reader};
        auto state = opened.column.InitScan(ctx);
        for (uint64_t anchor = 0; anchor < kRows;
             anchor += STANDARD_VECTOR_SIZE) {
          const auto span =
            std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
          duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
          duckdb::idx_t hits = 0;
          for (uint64_t g = anchor + 1; g < anchor + span; g += step(g)) {
            sel.set_index(hits++, g - anchor);
          }
          duckdb::Vector out{opened.column.Type(), STANDARD_VECTOR_SIZE};
          opened.column.GatherDense(state, anchor, sel, hits, span, out);
          for (duckdb::idx_t i = 0; i != hits; ++i) {
            ASSERT_NO_FATAL_FAILURE(
              ExpectText(out, i, anchor + sel.get_index(i), *value));
          }
        }
      }
      cache.SetMaxMemory(room);
    }
  }
}

TEST_F(DictionaryTest, ReadersShareDictionariesThatAreEvictedMeanwhile) {
  constexpr uint64_t kRows = 12 * 8192;
  constexpr uint64_t kReaders = 8;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 97 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("https://example.org/item/", (g * 7919) % 3001,
                        "/page");
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, kRows, 8192, value);
  const Opened opened{dir};
  ASSERT_TRUE(EveryBlockIsADictionary(opened.reader, opened.column));
  const auto matches = [&](const duckdb::Vector& out, duckdb::idx_t at,
                           uint64_t row) {
    const auto want = value(row);
    const auto got = out.GetValue(at);
    return want ? !got.IsNull() && duckdb::StringValue::Get(got) == *want
                : got.IsNull();
  };
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> mismatches{0};
  std::vector<std::thread> readers;
  for (uint64_t t = 0; t != kReaders; ++t) {
    readers.emplace_back([&, t] {
      std::mt19937_64 rng{t};
      for (int round = 0; round != 4; ++round) {
        irs::ReadContext ctx{opened.reader};
        auto state = opened.column.InitScan(ctx);
        for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
          const auto take =
            std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
          duckdb::Vector out{opened.column.Type(), STANDARD_VECTOR_SIZE};
          opened.column.Scan(state, out, take);
          for (duckdb::idx_t k = 0; k < take; k += 7) {
            mismatches += !matches(out, k, pos + k);
          }
        }
        irs::ColumnReader::PointReader points{opened.reader, opened.column};
        duckdb::Vector one{opened.column.Type(), 1};
        for (int i = 0; i != 1000; ++i) {
          const auto row = rng() % kRows;
          duckdb::FlatVector::ValidityMutable(one).Reset();
          points.FetchRow(row, one, 0);
          mismatches += !matches(one, 0, row);
        }
      }
    });
  }
  std::thread evictor{[&] {
    while (!stop.load()) {
      duckdb::GlobalObjectCache::Get().EvictToReduceMemory(size_t{1} << 40);
      std::this_thread::yield();
    }
  }};
  for (auto& reader : readers) {
    reader.join();
  }
  stop.store(true);
  evictor.join();
  EXPECT_EQ(0, mismatches.load());
}

TEST_F(DictionaryTest, FiltersLetGoOfTheRowGroupsTheyPassed) {
  constexpr uint64_t kRows = 40000;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, kRows, 4096, kStatus);
  const Opened opened{dir};
  const auto filter = tests::NullChecked(false);
  const auto filter_state = filter.State();
  irs::ReadContext ctx{opened.reader};
  auto state = opened.column.InitScan(ctx);
  uint64_t kept = 0;
  uint64_t expected = 0;
  for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
    const auto span = std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i != span; ++i) {
      sel.set_index(i, i);
      expected += kStatus(anchor + i).has_value() ? 1 : 0;
    }
    duckdb::Vector out{opened.column.Type(), STANDARD_VECTOR_SIZE};
    kept +=
      opened.column.GatherFilter(state, anchor, span, sel, span, *filter_state,
                                 irs::NullCheckKind::None, out);
    EXPECT_LE(state.segments.size(), 2) << "row " << anchor;
    EXPECT_LE(state.st.previous_states.size(), 1) << "row " << anchor;
  }
  EXPECT_EQ(expected, kept);
}

TEST_F(DictionaryTest, SealedRowGroupsLetGoOfTheirInput) {
  constexpr duckdb::idx_t kHalf = 512;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return Pseudo(g % kHalf, 40);
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker(kSeg)};
    auto& cw = w.OpenColumn(kField, duckdb::LogicalType::VARCHAR,
                            {.row_group_size = 2 * kHalf});
    duckdb::Vector source{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    auto* texts = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(source);
    for (duckdb::idx_t k = 0; k != kHalf; ++k) {
      texts[k] = duckdb::StringVector::AddString(source, *value(k));
    }
    duckdb::StringVector::AddAuxiliaryData(
      source, std::make_unique<irs::ImmutablePayloads>());
    duckdb::FlatVector::SetSize(source, kHalf);
    const auto& heap = source.GetBufferRef()->GetAuxiliaryData();
    ASSERT_NE(nullptr, heap);
    cw.Append(source, kHalf);
    cw.Append(source, kHalf);
    EXPECT_EQ(1, heap.use_count());
    w.Commit(0);
    dir.Seal(kSeg, *w.TakeReader());
  }
  const Opened opened{dir};
  irs::ReadContext ctx{opened.reader};
  auto state = opened.column.InitScan(ctx);
  ForEachVector(
    opened.column, state,
    [&](const duckdb::Vector& out, uint64_t pos, duckdb::idx_t count) {
      for (duckdb::idx_t k = 0; k != count; ++k) {
        ASSERT_NO_FATAL_FAILURE(ExpectText(out, k, pos + k, value));
      }
    });
}

TEST_F(DictionaryTest, DictionariesTooLargeToHoldReadBack) {
  constexpr uint64_t kDistinct = 5000;
  constexpr uint32_t kRows = 12000;
  const auto text = [](uint64_t k) {
    auto bytes = absl::StrCat(absl::Dec(k, absl::kZeroPad5), "/");
    bytes.resize(15000 + k % 100, static_cast<char>('a' + k % 26));
    return bytes;
  };
  const Value value = [&](uint64_t g) -> std::optional<std::string> {
    if (g % 19 == 0) {
      return std::nullopt;
    }
    return text(g * 7919 % kDistinct);
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, kRows, kRows, value);
  const Opened opened{dir};
  ASSERT_TRUE(EveryBlockIsADictionary(opened.reader, opened.column));
  irs::ReadContext ctx{opened.reader};
  {
    std::vector<std::unique_ptr<duckdb::Vector>> held;
    auto state = opened.column.InitScan(ctx);
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      held.push_back(std::make_unique<duckdb::Vector>(opened.column.Type(),
                                                      STANDARD_VECTOR_SIZE));
      opened.column.Scan(state, *held.back(),
                         std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE));
    }
    for (uint64_t g = 0; g != kRows; ++g) {
      ASSERT_NO_FATAL_FAILURE(ExpectText(*held[g / STANDARD_VECTOR_SIZE],
                                         g % STANDARD_VECTOR_SIZE, g, value));
    }
  }
  irs::ColumnReader::PointReader points{opened.reader, opened.column};
  duckdb::Vector one{opened.column.Type(), 1};
  for (uint64_t g = 0; g < kRows; g += 613) {
    duckdb::FlatVector::ValidityMutable(one).Reset();
    points.FetchRow(g, one, 0);
    ASSERT_NO_FATAL_FAILURE(ExpectText(one, 0, g, value));
  }
  const auto from = text(1200);
  const auto middle = text(2500);
  const std::vector<std::pair<tests::ColumnFilter, Passes>> filters = [&] {
    using enum duckdb::ExpressionType;
    std::vector<std::pair<tests::ColumnFilter, Passes>> out;
    out.emplace_back(
      tests::Compared(COMPARE_EQUAL, duckdb::Value{middle}),
      [&](const std::optional<std::string>& v) { return v && *v == middle; });
    out.emplace_back(
      tests::Compared(COMPARE_LESSTHAN, duckdb::Value{from}),
      [&](const std::optional<std::string>& v) { return v && *v < from; });
    out.emplace_back(tests::NullChecked(true),
                     [](const std::optional<std::string>& v) { return !v; });
    out.emplace_back(
      tests::Rowwise([](const duckdb::Value& v) {
        return !v.IsNull() && duckdb::StringValue::Get(v)[4] == '7';
      }),
      [](const std::optional<std::string>& v) { return v && (*v)[4] == '7'; });
    return out;
  }();
  for (size_t i = 0; i != filters.size(); ++i) {
    SCOPED_TRACE(i);
    const auto& [filter, passes] = filters[i];
    const auto filter_state = filter.State();
    auto state = opened.column.InitScan(ctx);
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
      ASSERT_NO_FATAL_FAILURE(ExpectFilteredSpan(
        opened.column, state, anchor,
        std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE), *filter_state,
        [](uint64_t g) { return g % 3 != 1; }, value, passes));
    }
  }
}

}  // namespace
