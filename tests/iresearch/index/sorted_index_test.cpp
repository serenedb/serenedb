////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <functional>
#include <limits>
#include <numeric>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/merge/order.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/writer.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/index/index_test.hpp"
#include "tests/iresearch/index/merge/support/segment_dump.hpp"
#include "tests/iresearch/index/merge/support/segment_gen.hpp"
#include "tests/iresearch/insert_field.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/value_chunks.hpp"

namespace {

using namespace tests::merge;

constexpr irs::field_id kKey = kFirstColumn;
constexpr irs::field_id kText = kFirstColumn + 2;
constexpr irs::field_id kList = kFirstColumn + 5;
constexpr irs::field_id kStruct = kFirstColumn + 6;
constexpr irs::field_id kNameField = tests::FieldIdFor("name");
constexpr irs::field_id kNameKeyColumn = tests::FieldIdFor("name_key");
constexpr irs::field_id kPkField = 900;
constexpr irs::field_id kNameColumn = 1000;
constexpr irs::field_id kSeqColumn = 1001;
constexpr irs::field_id kValueColumn = 1002;
constexpr irs::field_id kPrefixColumn = 1003;
constexpr irs::field_id kSameColumn = 1004;
constexpr irs::field_id kDateColumn = 1005;
constexpr irs::field_id kTitleColumn = 1006;
constexpr irs::field_id kDuplicatedColumn = 1007;
constexpr irs::field_id kTagsColumn = 1008;
constexpr irs::field_id kTypedColumn = 2000;

const auto kFullMerge = irs::index_utils::MakePolicy(
  irs::index_utils::CompactionCount{std::numeric_limits<size_t>::max()});

const std::vector<irs::SortKey> kByNameDesc{
  {{.column = kNameColumn, .order = duckdb::OrderType::DESCENDING}}};

const std::vector<irs::SortKey> kByNameDescThenKey{
  {{.column = kNameColumn, .order = duckdb::OrderType::DESCENDING},
   {.column = kNameKeyColumn}}};

int64_t RemovalKey(std::string_view key) {
  EXPECT_LE(key.size(), sizeof(int64_t));
  uint64_t packed = 0;
  for (const auto byte : key) {
    packed = packed << 8 | static_cast<uint8_t>(byte);
  }
  return static_cast<int64_t>(packed);
}

std::string NameOfKey(const duckdb::Value& key) {
  if (key.IsNull()) {
    return "<null>";
  }
  std::string name;
  for (auto packed = static_cast<uint64_t>(key.GetValue<int64_t>());
       packed != 0; packed >>= 8) {
    name.insert(name.begin(), static_cast<char>(packed & 0xFF));
  }
  return name;
}

void WriteValueAt(irs::ColWriter& columns, irs::doc_id_t doc, irs::field_id id,
                  const duckdb::LogicalType& type, const duckdb::Value& value) {
  auto& cw = columns.OpenColumn(id, type);
  duckdb::Vector v{type, 1};
  v.SetValue(0, value);
  duckdb::FlatVector::SetSize(v, 1);
  cw.Append(static_cast<uint32_t>(doc), v, 1);
}

void InsertRemovalKey(irs::SegmentWriter::Batch& doc, std::string_view key) {
  WriteValue(doc, kNameKeyColumn, duckdb::LogicalType::BIGINT,
             duckdb::Value::BIGINT(RemovalKey(key)));
}

void InsertName(irs::SegmentSession& trx, std::string_view name,
                bool sorted = true) {
  auto doc = trx.Insert();
  tests::StringField field{"name", name};
  field.id = kNameField;
  ASSERT_TRUE(tests::InsertField(doc, field));
  InsertRemovalKey(doc, name);
  if (sorted) {
    WriteValue(doc, kNameColumn, duckdb::LogicalType::VARCHAR,
               duckdb::Value{std::string{name}});
  }
}

struct NamedDoc {
  std::string_view name;
  size_t copies = 1;
  bool sorted = true;
};

void InsertSegment(const Writer& writer, std::span<const NamedDoc> docs) {
  auto trx = writer.Session();
  for (const auto& doc : docs) {
    for (size_t i = 0; i != doc.copies; ++i) {
      InsertName(trx, doc.name, doc.sorted);
    }
  }
  writer.Commit(trx);
}

std::vector<std::string> LiveStrings(const irs::SegmentView& segment,
                                     irs::field_id column) {
  std::vector<std::string> out;
  for (const auto& value : LiveValues(segment, column)) {
    out.push_back(value.IsNull() ? "<null>" : value.ToString());
  }
  return out;
}

std::vector<std::string> LiveNames(const irs::SegmentView& segment) {
  return LiveStrings(segment, kNameColumn);
}

std::vector<std::string> LiveIds(const irs::SegmentView& segment) {
  std::vector<std::string> ids;
  for (const auto& key : LiveValues(segment, kNameKeyColumn)) {
    ids.push_back(NameOfKey(key));
  }
  return ids;
}

std::vector<std::string> Chars(std::string_view names) {
  std::vector<std::string> out;
  for (const auto name : names) {
    out.emplace_back(1, name);
  }
  return out;
}

void ExpectLiveDocs(const irs::SegmentView& segment, std::string_view ids,
                    std::string_view unsorted = {}) {
  std::vector<std::string> names;
  for (const auto id : ids) {
    names.push_back(unsorted.contains(id) ? "<null>" : std::string{id});
  }
  EXPECT_EQ(Chars(ids), LiveIds(segment));
  EXPECT_EQ(names, LiveNames(segment));
}

std::vector<irs::doc_id_t> MaskedIds(const irs::SegmentView& segment) {
  std::vector<irs::doc_id_t> out;
  const auto* masked = segment.Deleted();
  const irs::doc_id_t end = segment.Docs();
  for (auto doc = irs::doc_limits::kMin; doc < end; ++doc) {
    if (masked && masked->Contains(doc)) {
      out.push_back(doc);
    }
  }
  return out;
}

size_t ValueCount(const irs::SegmentView& segment, irs::field_id column) {
  return static_cast<size_t>(absl::c_count_if(
    LiveValues(segment, column),
    [](const duckdb::Value& value) { return !value.IsNull(); }));
}

uint64_t LiveMatches(const tests::Reader& reader, irs::field_id field,
                     std::span<const std::string> terms) {
  uint64_t matches = 0;
  for (const auto& segment : reader) {
    const auto* postings = segment.Field(field);
    if (!postings) {
      continue;
    }
    const auto* masked = segment.Deleted();
    for (const auto& term : terms) {
      postings->ReadDocs(irs::ViewCast<irs::byte_type>(std::string_view{term}),
                         [&](irs::doc_id_t doc) {
                           matches += masked && masked->Contains(doc) ? 0 : 1;
                           return true;
                         });
    }
  }
  return matches;
}

duckdb::Value Tags(std::span<const std::string_view> tags) {
  std::vector<duckdb::Value> values;
  for (const auto tag : tags) {
    values.emplace_back(std::string{tag});
  }
  return duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, std::move(values));
}

std::vector<std::vector<std::string>> SegmentNames(const Writer& writer) {
  std::vector<std::vector<std::string>> out;
  for (const auto& segment : writer.GetSnapshot()) {
    out.push_back(LiveNames(segment));
  }
  return out;
}

void StoreJson(irs::SegmentWriter::Batch& doc, const tests::Document& src) {
  const auto store = [&](std::string_view name, irs::field_id column) {
    const auto* field = src.indexed.get(name);
    if (const auto* text = dynamic_cast<const tests::StringField*>(field)) {
      WriteValue(doc, column, duckdb::LogicalType::VARCHAR,
                 duckdb::Value{std::string{text->value()}});
    } else if (const auto* number =
                 dynamic_cast<const tests::DoubleField*>(field)) {
      WriteValue(doc, column, duckdb::LogicalType::DOUBLE,
                 duckdb::Value::DOUBLE(number->value()));
    }
  };
  store("name", kNameColumn);
  store("seq", kSeqColumn);
  store("value", kValueColumn);
  store("prefix", kPrefixColumn);
  store("same", kSameColumn);
  store("duplicated", kDuplicatedColumn);
}

void StoreEuroparlAt(irs::ColWriter& columns, irs::doc_id_t doc,
                     const tests::Document& src) {
  const auto* date =
    dynamic_cast<const tests::LongField*>(src.indexed.get("date"));
  const auto* title =
    dynamic_cast<const tests::StringField*>(src.indexed.get("title"));
  ASSERT_NE(nullptr, date);
  ASSERT_NE(nullptr, title);
  WriteValueAt(columns, doc, kDateColumn, duckdb::LogicalType::BIGINT,
               duckdb::Value::BIGINT(date->value()));
  WriteValueAt(columns, doc, kTitleColumn, duckdb::LogicalType::VARCHAR,
               duckdb::Value{std::string{title->value()}});
}

void StoreEuroparl(irs::SegmentWriter::Batch& doc, const tests::Document& src) {
  StoreEuroparlAt(*doc.Columns(), doc.DocId(), src);
}

class SortedIndexTestCase : public tests::IndexTestBase {
 protected:
  std::unique_ptr<Writer> OpenSorted(const std::vector<irs::SortKey>& spec) {
    dir().Clear();
    return OpenWriter(dir(), WriterOptions(duckdb::DEFAULT_ROW_GROUP_SIZE,
                                           SketchedColumns, spec));
  }

  std::unique_ptr<Writer> OpenPlain(const tests::IndexDir& dir) {
    return OpenWriter(
      dir, WriterOptions(duckdb::DEFAULT_ROW_GROUP_SIZE, SketchedColumns));
  }

  void WriteJson(const Writer& writer) {
    tests::JsonDocGenerator gen{resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory};
    tests::IndexSegment segment;
    auto session = writer.Session();
    write_segment(session, segment, gen, StoreJson);
    writer.Commit(session);
  }

  void WriteEuroparl(const Writer& writer, size_t batch_size) {
    tests::EuroparlDocTemplate doc;
    tests::DelimDocGenerator gen{resource("europarl.subset.txt"), doc};
    if (batch_size == 0) {
      tests::IndexSegment segment;
      auto session = writer.Session();
      write_segment(session, segment, gen, StoreEuroparl);
      writer.Commit(session);
      return;
    }
    irs::SegmentWriter segment{writer.Dir().Directory(),
                               writer.Options().Writer()};
    segment.SetFieldOptions(writer.Options().fields);
    segment.Start(irs::NextSegmentId(writer.Dir().SegmentIds()));
    const auto size = static_cast<irs::doc_id_t>(batch_size);
    const tests::Document* src = nullptr;
    do {
      irs::SegmentWriter::Batch batch{segment, size};
      irs::doc_id_t inserted = 0;
      while (inserted < size && (src = gen.next()) != nullptr) {
        const auto row = batch.DocId() + inserted;
        ASSERT_TRUE(tests::InsertFields(batch, row, src->indexed.begin(),
                                        src->indexed.end()));
        StoreEuroparlAt(*batch.Columns(), row, *src);
        ++inserted;
      }
      for (; inserted < size; ++inserted) {
        segment.Remove(batch.DocId() + inserted);
      }
    } while (src != nullptr);
    const auto written = segment.Flush();
    writer.Dir().Add({&written, 1});
  }

  static void ExpectSortedFlushes(const Writer& plain, const Writer& sorted,
                                  const std::vector<irs::SortKey>& spec) {
    const auto expected = plain.GetSnapshot();
    const auto actual = sorted.GetSnapshot();
    ASSERT_EQ(expected.size(), actual.size());
    for (size_t i = 0; i != expected.size(); ++i) {
      SCOPED_TRACE(absl::StrCat("segment ", i));
      EXPECT_EQ(expected[i].Docs(), actual[i].Docs());
      const irs::SegmentView* input[] = {&expected[i]};
      const auto dump = Dump(actual[i]);
      EXPECT_EQ("", FirstDifference(AlignTies(ExpectedSortedMerge(input, spec),
                                              dump, actual[i], spec),
                                    dump));
      ExpectSorted(actual[i], spec);
    }
  }

  static SegmentShape Shape(size_t docs, double null_ratio,
                            double delete_ratio = 0,
                            std::vector<size_t> columns = {0, 1, 2, 3, 4}) {
    SegmentShape shape;
    shape.docs = docs;
    shape.null_ratio = null_ratio;
    shape.delete_ratio = delete_ratio;
    shape.columns = std::move(columns);
    shape.mixed = irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
    return shape;
  }

  void CompactAndCheck(const Writer& writer,
                       const std::vector<irs::SortKey>& spec) {
    const auto before = writer.GetSnapshot();
    const auto inputs = Segments(before);
    ASSERT_LT(1, inputs.size());
    const auto expected = ExpectedSortedMerge(inputs, spec);
    ASSERT_NE(0, writer.Compact(kFullMerge));
    const auto after = writer.GetSnapshot();
    ASSERT_EQ(1, after.size());
    EXPECT_EQ(before.LiveDocs(), after[0].Docs());
    EXPECT_EQ(before.LiveDocs(), after[0].LiveDocs());
    EXPECT_EQ("", FirstDifference(expected, Dump(after[0])));
  }

  static void ExpectSorted(const irs::SegmentView& segment,
                           const std::vector<irs::SortKey>& spec) {
    std::vector<std::vector<duckdb::Value>> keys;
    for (const auto& key : spec) {
      keys.push_back(LiveValues(segment, key.column));
    }
    for (size_t row = 1; row < segment.LiveDocs(); ++row) {
      for (size_t k = 0; k != keys.size(); ++k) {
        const auto cmp =
          CompareKeyValues(keys[k][row - 1], keys[k][row], spec[k]);
        ASSERT_LE(cmp, 0) << "row " << row;
        if (cmp != 0) {
          break;
        }
      }
    }
  }

  void RemoveAfterCompaction(const std::vector<irs::SortKey>& spec,
                             double null_ratio) {
    auto writer = OpenSorted(spec);
    Generator gen{7};
    size_t next_id = 0;
    for (size_t s = 0; s != 4; ++s) {
      WriteSegment(*writer, gen, Shape(300, null_ratio, 0.2), next_id, &spec);
    }
    const auto live = writer->GetSnapshot().LiveDocs();
    ASSERT_NE(0, writer->Compact(kFullMerge));
    std::vector<std::string> removed;
    for (size_t id = 0; id < next_id; id += 5) {
      removed.push_back(absl::StrCat("doc-", id));
    }
    const auto hits = LiveMatches(writer->GetSnapshot(), kIdField, removed);
    RemoveTerms(*writer, kIdField, removed);
    const auto after = writer->GetSnapshot();
    ASSERT_EQ(1, after.size());
    EXPECT_GT(live, after.LiveDocs());
    EXPECT_EQ(live, after[0].Docs());
    EXPECT_EQ(live - hits, after[0].LiveDocs());
    ExpectSorted(after[0], spec);
    const auto* ids = after[0].Field(kIdField);
    ASSERT_NE(nullptr, ids);
    for (const auto& key : removed) {
      auto it = ids->iterator();
      if (!it->seek(irs::ViewCast<irs::byte_type>(std::string_view{key}))) {
        continue;
      }
      const auto postings = tests::PostingsOf(*ids, it->cookie());
      irs::doc_id_t docs[irs::doc_limits::kBlockSize];
      uint32_t freqs[irs::doc_limits::kBlockSize];
      const auto* mask = after[0].Deleted();
      ASSERT_NE(nullptr, mask);
      for (auto n = postings->NextDocs(docs, freqs); n != 0;
           n = postings->NextDocs(docs, freqs)) {
        for (uint32_t i = 0; i != n; ++i) {
          EXPECT_TRUE(mask->Contains(docs[i])) << key;
        }
      }
    }
  }
};

const auto kTestValuesSorted =
  ::testing::Combine(::testing::ValuesIn(tests::kDirParams));

}  // namespace

TEST_P(SortedIndexTestCase, simple_sequential) {
  const std::vector<irs::SortKey> spec{
    {{.column = kNameColumn, .order = duckdb::OrderType::DESCENDING}}};
  const auto plain_dir = MemoryDir();
  auto plain = OpenPlain(plain_dir);
  auto sorted = OpenSorted(spec);
  WriteJson(*plain);
  WriteJson(*sorted);
  ExpectSortedFlushes(*plain, *sorted, spec);

  const auto inserted = plain->GetSnapshot();
  const auto reader = sorted->GetSnapshot();
  ASSERT_EQ(1, inserted.size());
  ASSERT_EQ(1, reader.size());
  auto names = LiveNames(inserted[0]);
  ASSERT_EQ(32, names.size());
  std::ranges::sort(names, std::greater{});
  EXPECT_EQ(names, LiveNames(reader[0]));
  EXPECT_EQ("~", names.front());
  EXPECT_EQ("!", names.back());
  EXPECT_EQ(32, reader[0].Docs());
  EXPECT_EQ(32, reader[0].LiveDocs());
  EXPECT_EQ(32, ValueCount(reader[0], kNameColumn));
  EXPECT_EQ(32, ValueCount(reader[0], kSeqColumn));
  EXPECT_EQ(32, ValueCount(reader[0], kSameColumn));
  EXPECT_EQ(17, ValueCount(reader[0], kValueColumn));
  EXPECT_EQ(13, ValueCount(reader[0], kDuplicatedColumn));
  EXPECT_EQ(10, ValueCount(reader[0], kPrefixColumn));
  const auto sorted_names = LiveNames(reader[0]);
  const auto prefixes = LiveValues(reader[0], kPrefixColumn);
  ASSERT_EQ(sorted_names.size(), prefixes.size());
  std::vector<std::string> prefixed;
  for (size_t row = 0; row != prefixes.size(); ++row) {
    if (!prefixes[row].IsNull()) {
      prefixed.push_back(
        absl::StrCat(sorted_names[row], "=", prefixes[row].ToString()));
    }
  }
  EXPECT_EQ((std::vector<std::string>{"Z=abcdrer", "X=bateradsfsfasdf", "U=abc",
                                      "P=abde", "I=bcd", "D=abcde", "A=abcd",
                                      "@=ahtrtrt", "%=abcy", "$=abcy"}),
            prefixed);
}

TEST_P(SortedIndexTestCase, reader_components) {
  auto writer = OpenSorted(kByNameDesc);
  WriteJson(*writer);

  auto check = [](const tests::Reader& reader, uint64_t live) {
    ASSERT_EQ(1, reader.size());
    const auto& segment = reader[0];
    EXPECT_EQ(32, segment.Docs());
    EXPECT_EQ(live, segment.LiveDocs());
    EXPECT_NE(nullptr, segment.Field(kNameField));
    ASSERT_NE(nullptr, segment.Column(kNameColumn));
    const auto names = LiveNames(segment);
    EXPECT_EQ(live, names.size());
    EXPECT_TRUE(std::ranges::is_sorted(names, std::greater{}));
  };

  auto full = dir().Reopen().Read();
  check(full, 32);

  tests::Remove(dir(), {kNameField, {"A", "~"}});

  full = dir().Reopen().Read();
  check(full, 30);
  const auto names = LiveNames(full[0]);
  EXPECT_EQ(names.end(), std::ranges::find(names, "A"));
  EXPECT_EQ("Z", names.front());
  const auto* mask = full[0].Deleted();
  ASSERT_NE(nullptr, mask);
  EXPECT_TRUE(mask->Contains(irs::doc_limits::kMin));
}

TEST_P(SortedIndexTestCase, a_flush_tells_where_each_fed_row_went) {
  auto writer = OpenSorted(kByNameDesc);
  constexpr std::array<std::string_view, 6> kNames{"c", "a", "e",
                                                   "b", "f", "d"};
  auto trx = writer->Session();
  for (const auto name : kNames) {
    InsertName(trx, name);
  }
  const auto flushed = trx.Flush(true);
  ASSERT_EQ(1, flushed.size());
  const auto& segment = flushed.front();
  const auto names = LiveStrings(segment.View(), kNameColumn);
  EXPECT_EQ((std::vector<std::string>{"f", "e", "d", "c", "b", "a"}), names);
  ASSERT_EQ(kNames.size(), segment.fed_docs.size());
  for (size_t row = 0; row != kNames.size(); ++row) {
    EXPECT_EQ(kNames[row], names[segment.fed_docs[row]]) << row;
  }
  trx.Abort();
}

TEST_P(SortedIndexTestCase, a_flush_in_feed_order_tells_nothing) {
  const auto dir = MemoryDir();
  auto writer = OpenPlain(dir);
  auto trx = writer->Session();
  for (const auto name : {"c", "a", "b"}) {
    InsertName(trx, name);
  }
  const auto flushed = trx.Flush(true);
  ASSERT_EQ(1, flushed.size());
  EXPECT_TRUE(flushed.front().fed_docs.empty());
  trx.Abort();
}

TEST_P(SortedIndexTestCase, a_sorted_writer_counts_its_sort_within_the_limit) {
  constexpr size_t kLimit = size_t{256} << 10;
  constexpr uint32_t kDocs = 20000;
  const std::vector<irs::SortKey> spec{{{.column = kTypedColumn}}};
  irs::KeyFootprint keys;
  keys.AddColumn(duckdb::LogicalType::BIGINT, 0);
  for (const bool sorted : {false, true}) {
    SCOPED_TRACE(sorted);
    auto options =
      WriterOptions(duckdb::DEFAULT_ROW_GROUP_SIZE, SketchedColumns,
                    sorted ? spec : std::vector<irs::SortKey>{});
    options.limits.memory = kLimit;
    const auto dir = MemoryDir();
    const auto writer = OpenWriter(dir, std::move(options));
    auto trx = writer->Session();
    for (uint32_t i = 0; i != kDocs; ++i) {
      auto doc = trx.Insert();
      WriteValue(doc, kTypedColumn, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT((int64_t{i} * 7919) % kDocs));
    }
    writer->Commit(trx);
    const auto reader = writer->GetSnapshot();
    const auto segments = Segments(reader);
    EXPECT_EQ(kDocs, reader.Docs());
    if (!sorted) {
      EXPECT_EQ(1, segments.size());
      continue;
    }
    EXPECT_LT(1, segments.size());
    for (const auto* segment : segments) {
      const uint64_t rows = segment->Docs();
      EXPECT_LE(
        keys.ArrayBytes(rows) + keys.SortBytes(rows) + rows * sizeof(uint32_t),
        kLimit);
      ExpectSorted(*segment, spec);
    }
  }
}

TEST_P(SortedIndexTestCase, a_sorted_writer_counts_its_sort_by_several_keys) {
  constexpr size_t kLimit = size_t{256} << 10;
  constexpr uint32_t kDocs = 20000;
  constexpr irs::field_id kKeys = 3;
  std::vector<irs::SortKey> spec;
  irs::KeyFootprint keys;
  for (irs::field_id k = 0; k != kKeys; ++k) {
    spec.push_back({.column = kTypedColumn + k});
    keys.AddColumn(duckdb::LogicalType::BIGINT, 0);
  }
  constexpr auto kRowBytes = kKeys * sizeof(int64_t) + sizeof(uint32_t);
  auto options =
    WriterOptions(duckdb::DEFAULT_ROW_GROUP_SIZE, SketchedColumns, spec);
  options.limits.memory = kLimit;
  const auto dir = MemoryDir();
  const auto writer = OpenWriter(dir, std::move(options));
  auto trx = writer->Session();
  for (uint32_t i = 0; i != kDocs; ++i) {
    auto doc = trx.Insert();
    for (irs::field_id k = 0; k != kKeys; ++k) {
      WriteValue(doc, kTypedColumn + k, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT(
                   (int64_t{i} * static_cast<int64_t>(7919 + k)) % kDocs));
    }
  }
  writer->Commit(trx);
  const auto reader = writer->GetSnapshot();
  const auto segments = Segments(reader);
  EXPECT_EQ(kDocs, reader.Docs());
  EXPECT_LT(1, segments.size());
  for (const auto* segment : segments) {
    const uint64_t rows = segment->Docs() - 1;
    EXPECT_LE(keys.ArrayBytes(rows) + keys.SortBytes(rows) + rows * kRowBytes,
              kLimit);
    ExpectSorted(*segment, spec);
  }
}

TEST_P(SortedIndexTestCase, simple_sequential_compact) {
  {
    auto writer = OpenSorted(kByNameDesc);
    tests::JsonDocGenerator gen{resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory};
    tests::LimitingDocGenerator head{gen, 0, 15};
    tests::IndexSegment segment;
    {
      auto session = writer->Session();
      write_segment(session, segment, head, StoreJson);
      writer->Commit(session);
    }
    {
      auto session = writer->Session();
      write_segment(session, segment, gen, StoreJson);
      writer->Commit(session);
    }
    const auto flushed = writer->GetSnapshot();
    ASSERT_EQ(2, flushed.size());
    EXPECT_EQ(15, flushed[0].Docs());
    EXPECT_EQ(17, flushed[1].Docs());
    EXPECT_EQ((std::vector<std::vector<std::string>>{
                Chars("ONMLKJIHGFEDCBA"), Chars("~ZYXWVUTSRQP@%$#!")}),
              SegmentNames(*writer));
    CompactAndCheck(*writer, kByNameDesc);
    EXPECT_EQ((std::vector<std::vector<std::string>>{
                Chars("~ZYXWVUTSRQPONMLKJIHGFEDCBA@%$#!")}),
              SegmentNames(*writer));
  }
  const std::vector<irs::SortKey> spec{
    {{.column = kText, .null_order = duckdb::OrderByNullType::NULLS_FIRST},
     {.column = kKey}}};
  const auto plain_dir = MemoryDir();
  auto plain = OpenPlain(plain_dir);
  auto sorted = OpenSorted(spec);
  for (auto* writer : {plain.get(), sorted.get()}) {
    Generator gen{11};
    size_t next_id = 0;
    WriteSegment(*writer, gen, Shape(500, 0.2, 0.1), next_id);
    WriteSegment(*writer, gen, Shape(700, 0.4, 0, {0, 2, 3}), next_id);
  }
  ExpectSortedFlushes(*plain, *sorted, spec);
  const auto flushed = sorted->GetSnapshot();
  ASSERT_EQ(2, flushed.size());
  EXPECT_EQ(500, flushed[0].Docs());
  EXPECT_GT(500, flushed[0].LiveDocs());
  EXPECT_EQ(700, flushed[1].Docs());
  EXPECT_EQ(700, flushed[1].LiveDocs());
  CompactAndCheck(*sorted, spec);
  const auto merged = sorted->GetSnapshot();
  const auto actual = Dump(merged[0]);
  const auto plain_snapshot = plain->GetSnapshot();
  EXPECT_EQ("", FirstDifference(
                  AlignTies(ExpectedSortedMerge(Segments(plain_snapshot), spec),
                            actual, merged[0], spec),
                  actual));
}

TEST_P(SortedIndexTestCase, simple_sequential_already_sorted) {
  const std::vector<irs::SortKey> spec{
    {{.column = kSameColumn}, {.column = kSeqColumn}}};
  const auto plain_dir = MemoryDir();
  auto plain = OpenPlain(plain_dir);
  auto sorted = OpenSorted(spec);
  WriteJson(*plain);
  WriteJson(*sorted);
  ExpectSortedFlushes(*plain, *sorted, spec);
  const auto expected = plain->GetSnapshot();
  const auto actual = sorted->GetSnapshot();
  ASSERT_EQ(1, actual.size());
  EXPECT_EQ("", FirstDifference(Dump(expected[0]), Dump(actual[0])));
}

TEST_P(SortedIndexTestCase, europarl) {
  const std::vector<irs::SortKey> spec{
    {{.column = kDateColumn, .order = duckdb::OrderType::DESCENDING},
     {.column = kTitleColumn}}};
  const auto plain_dir = MemoryDir();
  auto plain = OpenPlain(plain_dir);
  auto sorted = OpenSorted(spec);
  WriteEuroparl(*plain, 0);
  WriteEuroparl(*sorted, 0);
  ExpectSortedFlushes(*plain, *sorted, spec);
}

TEST_P(SortedIndexTestCase, europarl_docs_batched) {
  const std::vector<irs::SortKey> spec{
    {{.column = kTitleColumn,
      .null_order = duckdb::OrderByNullType::NULLS_FIRST},
     {.column = kDateColumn}}};
  const auto plain_dir = MemoryDir();
  auto plain = OpenPlain(plain_dir);
  auto sorted = OpenSorted(spec);
  WriteEuroparl(*plain, 64);
  WriteEuroparl(*sorted, 64);
  const auto reader = sorted->GetSnapshot();
  ASSERT_EQ(1, reader.size());
  EXPECT_EQ(1024, reader[0].Docs());
  EXPECT_EQ(1000, reader[0].LiveDocs());
  ExpectSortedFlushes(*plain, *sorted, spec);
}

TEST_P(SortedIndexTestCase, multi_valued_sorting_field) {
  {
    auto writer = OpenSorted(
      {{.column = kTagsColumn, .order = duckdb::OrderType::DESCENDING}});
    const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
    struct Tagged {
      std::string_view name;
      duckdb::Value tags;
    };
    const Tagged docs[] = {
      {.name = "A", .tags = Tags({"A", "B"})},
      {.name = "B", .tags = Tags({"C", "D"})},
      {.name = "C", .tags = Tags({"C"})},
      {.name = "D", .tags = Tags({})},
      {.name = "E", .tags = duckdb::Value{type}},
    };
    {
      auto trx = writer->Session();
      for (const auto& [name, tags] : docs) {
        auto doc = trx.Insert();
        InsertRemovalKey(doc, name);
        WriteValue(doc, kTagsColumn, type, tags);
      }
      writer->Commit(trx);
    }
    const auto reader = writer->GetSnapshot();
    ASSERT_EQ(1, reader.size());
    EXPECT_EQ(5, reader[0].Docs());
    EXPECT_EQ(Chars("BCADE"), LiveIds(reader[0]));
    EXPECT_EQ((std::vector<std::string>{
                Tags({"C", "D"}).ToString(), Tags({"C"}).ToString(),
                Tags({"A", "B"}).ToString(), Tags({}).ToString(), "<null>"}),
              LiveStrings(reader[0], kTagsColumn));
  }
  const std::vector<irs::SortKey> spec{
    {{.column = kList, .null_order = duckdb::OrderByNullType::NULLS_FIRST},
     {.column = kStruct, .order = duckdb::OrderType::DESCENDING},
     {.column = kKey}}};
  const auto plain_dir = MemoryDir();
  auto plain = OpenPlain(plain_dir);
  auto sorted = OpenSorted(spec);
  for (auto* writer : {plain.get(), sorted.get()}) {
    Generator gen{12};
    size_t next_id = 0;
    WriteSegment(*writer, gen, Shape(600, 0.2, 0, {0, 5, 6}), next_id);
    WriteSegment(*writer, gen, Shape(400, 0.1, 0.2, {0, 2, 5, 6}), next_id);
  }
  ExpectSortedFlushes(*plain, *sorted, spec);
  CompactAndCheck(*sorted, spec);
}

TEST_P(SortedIndexTestCase, check_document_order_after_compaction_dense) {
  {
    auto writer = OpenSorted(kByNameDesc);
    InsertSegment(*writer, {{.name = "A"}, {.name = "C"}});
    InsertSegment(*writer, {{.name = "B"}, {.name = "D"}});
    const auto flushed = writer->GetSnapshot();
    ASSERT_EQ(2, flushed.size());
    ExpectLiveDocs(flushed[0], "CA");
    ExpectLiveDocs(flushed[1], "DB");
    CompactAndCheck(*writer, kByNameDesc);
    const auto merged = writer->GetSnapshot();
    ASSERT_EQ(1, merged.size());
    ExpectLiveDocs(merged[0], "DCBA");
  }
  const std::vector<irs::SortKey> spec{{{.column = kKey}}};
  auto writer = OpenSorted(spec);
  Generator gen{1};
  size_t next_id = 0;
  for (size_t s = 0; s != 3; ++s) {
    WriteSegment(*writer, gen, Shape(400, 0), next_id, &spec);
  }
  CompactAndCheck(*writer, spec);
}

TEST_P(SortedIndexTestCase,
       check_document_order_after_compaction_dense_with_removals) {
  {
    auto writer = OpenSorted(kByNameDesc);
    InsertSegment(*writer, {{.name = "A"}, {.name = "C"}});
    InsertSegment(*writer, {{.name = "B"}, {.name = "D"}});
    RemoveTerms(*writer, kNameField, std::vector<std::string>{"C"});
    const auto flushed = writer->GetSnapshot();
    ASSERT_EQ(2, flushed.size());
    EXPECT_EQ(2, flushed[0].Docs());
    EXPECT_EQ(1, flushed[0].LiveDocs());
    EXPECT_EQ((std::vector<irs::doc_id_t>{0}), MaskedIds(flushed[0]));
    ExpectLiveDocs(flushed[0], "A");
    EXPECT_EQ(2, flushed[1].Docs());
    EXPECT_EQ(2, flushed[1].LiveDocs());
    EXPECT_EQ(std::vector<irs::doc_id_t>{}, MaskedIds(flushed[1]));
    ExpectLiveDocs(flushed[1], "DB");
    CompactAndCheck(*writer, kByNameDesc);
    const auto merged = writer->GetSnapshot();
    ASSERT_EQ(1, merged.size());
    ExpectLiveDocs(merged[0], "DBA");
  }
  const std::vector<irs::SortKey> spec{
    {{.column = kKey, .order = duckdb::OrderType::DESCENDING}}};
  {
    auto writer = OpenSorted(spec);
    Generator gen{2};
    size_t next_id = 0;
    for (size_t s = 0; s != 3; ++s) {
      WriteSegment(*writer, gen, Shape(400, 0, 0.3), next_id, &spec);
    }
    CompactAndCheck(*writer, spec);
  }
  RemoveAfterCompaction(spec, 0);
}

TEST_P(SortedIndexTestCase, sorted_flush_of_every_column_kind) {
  const std::vector<irs::SortKey> spec{
    {{.column = kTypedColumn, .order = duckdb::OrderType::DESCENDING},
     {.column = kTypedColumn + 5,
      .null_order = duckdb::OrderByNullType::NULLS_FIRST}}};
  using duckdb::LogicalType;
  using duckdb::Value;
  const auto text = [](std::string_view prefix, int64_t i) {
    return Value{absl::StrCat(prefix, i)};
  };
  const auto tagged = [](Value a, std::vector<Value> tags) {
    return Value::STRUCT(
      {{"a", std::move(a)},
       {"b", Value::LIST(LogicalType::VARCHAR, std::move(tags))}});
  };
  const auto value_of = [&](size_t column, int64_t i) -> Value {
    switch (column) {
      case 0:
        return Value::BIGINT(i * 7919 % 97);
      case 1:
        return i % 7 == 0
                 ? Value{LogicalType::MAP(LogicalType::VARCHAR,
                                          LogicalType::BIGINT)}
                 : Value::MAP(LogicalType::VARCHAR, LogicalType::BIGINT,
                              {Value{"a"}, Value{"b"}},
                              {Value::BIGINT(i % 5), Value::BIGINT(i % 3)});
      case 2:
        return Value::ARRAY(LogicalType::INTEGER,
                            {Value::INTEGER(static_cast<int32_t>(i % 10)),
                             Value::INTEGER(static_cast<int32_t>(i * 3 % 10)),
                             Value::INTEGER(static_cast<int32_t>(i * 7 % 10))});
      case 3:
        return Value::LIST(
          {tagged(Value::BIGINT(i % 4), {text("x", i % 9), Value{"y"}}),
           tagged(Value::BIGINT(1), {})});
      case 4:
        return (i % 3 == 0   ? Value::BIGINT(i)
                : i % 3 == 1 ? text("s", i)
                             : Value{LogicalType::VARCHAR})
          .DefaultCastAs(LogicalType::VARIANT());
      case 5:
        return i % 11 == 0 ? Value{LogicalType::DECIMAL(18, 3)}
                           : Value::DECIMAL(i % 13 * 1125, 18, 3);
      case 6:
        return Value::TIMESTAMP(
          duckdb::timestamp_t{(int64_t{1'767'225'600} + i) * 1'000'000});
      case 7:
        return Value::UUID(absl::StrFormat("00000000-0000-0000-0000-%012d", i));
      case 8:
        return Value::HUGEINT(duckdb::hugeint_t{i * 1'000'000'000'000});
      default:
        return Value::STRUCT(
          {{"x", Value::BIGINT(i % 3)},
           {"tags", Value::LIST({text("t", i % 4), Value{"u"}})}});
    }
  };
  std::vector<LogicalType> types;
  for (size_t column = 0; column != 10; ++column) {
    types.push_back(value_of(column, 1).type());
  }
  const auto chunks = tests::ValueChunks(types, 5000, value_of);
  ASSERT_LT(2, chunks.size());
  const auto plain_dir = MemoryDir();
  auto plain = OpenPlain(plain_dir);
  auto sorted = OpenSorted(spec);
  for (auto* writer : {plain.get(), sorted.get()}) {
    for (size_t half = 0; half != 2; ++half) {
      auto trx = writer->Session();
      for (size_t c = half; c < chunks.size(); c += 2) {
        auto& chunk = *chunks[c];
        irs::ColWriter* columns = nullptr;
        uint64_t first = 0;
        for (duckdb::idx_t i = 0; i != chunk.size(); ++i) {
          auto doc = trx.Insert();
          if (i == 0) {
            first = static_cast<uint32_t>(doc.DocId());
          }
          tests::StringField pk{"pk", absl::StrCat(c, "-", i)};
          pk.id = kPkField;
          ASSERT_TRUE(tests::InsertField(doc, pk));
          columns = doc.Columns();
        }
        for (duckdb::idx_t col = 0; col != chunk.ColumnCount(); ++col) {
          columns
            ->OpenColumn(static_cast<irs::field_id>(kTypedColumn + col),
                         chunk.data[col].GetType())
            .Append(first, chunk.data[col], chunk.size());
        }
      }
      writer->Commit(trx);
    }
  }
  ExpectSortedFlushes(*plain, *sorted, spec);
  CompactAndCheck(*sorted, spec);
}

TEST_P(SortedIndexTestCase,
       check_document_order_after_compaction_sparse_with_gaps) {
  {
    const std::vector<irs::SortKey> by_name{
      {{.column = kNameColumn,
        .order = duckdb::OrderType::DESCENDING,
        .null_order = duckdb::OrderByNullType::NULLS_FIRST},
       {.column = kNameKeyColumn}}};
    auto writer = OpenSorted(by_name);
    InsertSegment(*writer, {{.name = "A", .copies = 5, .sorted = false},
                            {.name = "B"},
                            {.name = "C", .copies = 3, .sorted = false},
                            {.name = "D"},
                            {.name = "M", .copies = 2, .sorted = false},
                            {.name = "N"}});
    InsertSegment(*writer, {{.name = "G", .sorted = false},
                            {.name = "H"},
                            {.name = "J"},
                            {.name = "E", .copies = 7, .sorted = false},
                            {.name = "F"},
                            {.name = "K", .copies = 8, .sorted = false},
                            {.name = "L"}});
    constexpr std::string_view kUnsorted = "ACEGKM";
    {
      const auto flushed = writer->GetSnapshot();
      ASSERT_EQ(2, flushed.size());
      ExpectLiveDocs(flushed[0], "AAAAACCCMMNDB", kUnsorted);
      ExpectLiveDocs(flushed[1], "EEEEEEEGKKKKKKKKLJHF", kUnsorted);
    }
    RemoveTerms(*writer, kNameField,
                std::vector<std::string>{"C", "D", "E", "F", "J"});
    const auto flushed = writer->GetSnapshot();
    ASSERT_EQ(2, flushed.size());
    EXPECT_EQ(13, flushed[0].Docs());
    EXPECT_EQ(9, flushed[0].LiveDocs());
    EXPECT_EQ((std::vector<irs::doc_id_t>{5, 6, 7, 11}), MaskedIds(flushed[0]));
    ExpectLiveDocs(flushed[0], "AAAAAMMNB", kUnsorted);
    EXPECT_EQ(20, flushed[1].Docs());
    EXPECT_EQ(11, flushed[1].LiveDocs());
    EXPECT_EQ((std::vector<irs::doc_id_t>{0, 1, 2, 3, 4, 5, 6, 17, 19}),
              MaskedIds(flushed[1]));
    ExpectLiveDocs(flushed[1], "GKKKKKKKKLH", kUnsorted);
    CompactAndCheck(*writer, by_name);
    const auto merged = writer->GetSnapshot();
    ASSERT_EQ(1, merged.size());
    ExpectLiveDocs(merged[0], "AAAAAGKKKKKKKKMMNLHB", kUnsorted);
  }
  {
    auto writer = OpenSorted(kByNameDesc);
    InsertSegment(*writer, {{.name = "X", .sorted = false},
                            {.name = "Y", .sorted = false}});
    InsertSegment(*writer, {{.name = "A"}, {.name = "B"}});
    const auto flushed = writer->GetSnapshot();
    ASSERT_EQ(2, flushed.size());
    EXPECT_EQ(nullptr, flushed[0].Column(kNameColumn));
    ExpectLiveDocs(flushed[0], "XY", "XY");
    ExpectLiveDocs(flushed[1], "BA");
    CompactAndCheck(*writer, kByNameDesc);
    const auto merged = writer->GetSnapshot();
    ASSERT_EQ(1, merged.size());
    ExpectLiveDocs(merged[0], "BAXY", "XY");
  }
  const std::vector<irs::SortKey> spec{
    {{.column = kKey, .null_order = duckdb::OrderByNullType::NULLS_FIRST},
     {.column = kText}}};
  auto writer = OpenSorted(spec);
  Generator gen{3};
  size_t next_id = 0;
  WriteSegment(*writer, gen, Shape(300, 0.3), next_id, &spec);
  WriteSegment(*writer, gen, Shape(300, 0.3, 0, {1, 2, 3}), next_id, &spec);
  WriteSegment(*writer, gen, Shape(300, 0.3, 0, {1, 3, 4}), next_id, &spec);
  WriteSegment(*writer, gen, Shape(300, 0.3), next_id, &spec);
  CompactAndCheck(*writer, spec);
}

TEST_P(SortedIndexTestCase, check_document_order_after_compaction_sparse) {
  {
    auto writer = OpenSorted(kByNameDescThenKey);
    InsertSegment(
      *writer, {{.name = "C", .sorted = false}, {.name = "A"}, {.name = "E"}});
    InsertSegment(*writer, {{.name = "B"},
                            {.name = "D", .sorted = false},
                            {.name = "F"},
                            {.name = "G", .sorted = false}});
    const auto flushed = writer->GetSnapshot();
    ASSERT_EQ(2, flushed.size());
    ExpectLiveDocs(flushed[0], "EAC", "CDG");
    ExpectLiveDocs(flushed[1], "FBDG", "CDG");
    EXPECT_EQ(2, ValueCount(flushed[0], kNameColumn));
    EXPECT_EQ(2, ValueCount(flushed[1], kNameColumn));
    CompactAndCheck(*writer, kByNameDescThenKey);
    const auto merged = writer->GetSnapshot();
    ASSERT_EQ(1, merged.size());
    ExpectLiveDocs(merged[0], "FEBACDG", "CDG");
    EXPECT_EQ(4, ValueCount(merged[0], kNameColumn));
  }
  const std::vector<irs::SortKey> spec{
    {{.column = kText, .null_order = duckdb::OrderByNullType::NULLS_FIRST}}};
  auto writer = OpenSorted(spec);
  Generator gen{4};
  size_t next_id = 0;
  for (size_t s = 0; s != 4; ++s) {
    WriteSegment(*writer, gen, Shape(300, 0.4), next_id, &spec);
  }
  CompactAndCheck(*writer, spec);
}

TEST_P(SortedIndexTestCase,
       check_document_order_after_compaction_sparse_already_sorted) {
  {
    auto writer = OpenSorted(kByNameDesc);
    InsertSegment(*writer, {{.name = "A"}, {.name = "C", .sorted = false}});
    InsertSegment(*writer, {{.name = "B"}, {.name = "D", .sorted = false}});
    const auto flushed = writer->GetSnapshot();
    ASSERT_EQ(2, flushed.size());
    ExpectLiveDocs(flushed[0], "AC", "CD");
    ExpectLiveDocs(flushed[1], "BD", "CD");
    CompactAndCheck(*writer, kByNameDesc);
    const auto merged = writer->GetSnapshot();
    ASSERT_EQ(1, merged.size());
    ExpectLiveDocs(merged[0], "BACD", "CD");
    EXPECT_EQ(2, ValueCount(merged[0], kNameColumn));
  }
  const std::vector<irs::SortKey> spec{{{.column = kKey}}};
  auto writer = OpenSorted(spec);
  Generator gen{5};
  size_t next_id = 0;
  for (size_t s = 0; s != 4; ++s) {
    const auto shape = Shape(300, 0.3);
    auto docs = GenerateDocs(gen, shape, next_id);
    for (size_t i = 0; i != docs.size(); ++i) {
      docs[i].values[0] =
        duckdb::Value::BIGINT(static_cast<int64_t>(s * 1000 + i));
    }
    if (s == 3) {
      for (size_t i = 150; i != docs.size(); ++i) {
        docs[i].values[0].reset();
      }
    }
    InsertDocs(*writer, shape, docs);
  }
  const auto before = writer->GetSnapshot();
  ASSERT_EQ(4, before.size());
  for (size_t s = 0; s != before.size(); ++s) {
    std::vector<std::string> keys;
    for (size_t i = 0; i != 300; ++i) {
      keys.push_back(s == 3 && i >= 150 ? "<null>"
                                        : absl::StrCat(s * 1000 + i));
    }
    EXPECT_EQ(keys, LiveStrings(before[s], kKey)) << "segment " << s;
  }
  const auto expected = ExpectedMerge(Segments(before));
  CompactAndCheck(*writer, spec);
  EXPECT_EQ("", FirstDifference(expected, Dump(writer->GetSnapshot()[0])));
}

TEST_P(SortedIndexTestCase,
       check_document_order_after_compaction_sparse_with_removals) {
  {
    auto writer = OpenSorted(kByNameDescThenKey);
    InsertSegment(
      *writer, {{.name = "C", .sorted = false}, {.name = "A"}, {.name = "E"}});
    InsertSegment(*writer, {{.name = "B"},
                            {.name = "D", .sorted = false},
                            {.name = "F"},
                            {.name = "G", .sorted = false}});
    RemoveTerms(*writer, kNameField, std::vector<std::string>{"B", "D", "E"});
    const auto flushed = writer->GetSnapshot();
    ASSERT_EQ(2, flushed.size());
    EXPECT_EQ(3, flushed[0].Docs());
    EXPECT_EQ(2, flushed[0].LiveDocs());
    EXPECT_EQ((std::vector<irs::doc_id_t>{0}), MaskedIds(flushed[0]));
    ExpectLiveDocs(flushed[0], "AC", "CG");
    EXPECT_EQ(4, flushed[1].Docs());
    EXPECT_EQ(2, flushed[1].LiveDocs());
    EXPECT_EQ((std::vector<irs::doc_id_t>{1, 2}), MaskedIds(flushed[1]));
    ExpectLiveDocs(flushed[1], "FG", "CG");
    CompactAndCheck(*writer, kByNameDescThenKey);
    const auto merged = writer->GetSnapshot();
    ASSERT_EQ(1, merged.size());
    ExpectLiveDocs(merged[0], "FACG", "CG");
    EXPECT_EQ(2, ValueCount(merged[0], kNameColumn));
  }
  const std::vector<irs::SortKey> spec{
    {{.column = kText,
      .order = duckdb::OrderType::DESCENDING,
      .null_order = duckdb::OrderByNullType::NULLS_FIRST}}};
  {
    auto writer = OpenSorted(spec);
    Generator gen{6};
    size_t next_id = 0;
    for (size_t s = 0; s != 4; ++s) {
      WriteSegment(*writer, gen, Shape(300, 0.3, 0.4), next_id, &spec);
    }
    CompactAndCheck(*writer, spec);
  }
  RemoveAfterCompaction(spec, 0.3);
}

INSTANTIATE_TEST_SUITE_P(SortedIndexTest, SortedIndexTestCase,
                         kTestValuesSorted, SortedIndexTestCase::to_string);
