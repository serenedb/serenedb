////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/norm_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/norm_reader_impl.hpp>
#include <iresearch/formats/term_reader.hpp>
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/merge/sort_spec.hpp>
#include <iresearch/index/merge_writer.hpp>
#include <iresearch/index/norm.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/utils/enum_name.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <limits>
#include <optional>
#include <random>
#include <unordered_map>
#include <unordered_set>

#include "formats/column/test_cs_helpers.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "index/merge/support/segment_dump.hpp"
#include "index/merge/support/segment_gen.hpp"
#include "index_dir.hpp"
#include "index_tests.hpp"
#include "insert_field.hpp"
#include "postings_cursor.hpp"
#include "utils/write_helpers.hpp"

namespace {

irs::bstring NumericTerm(auto value) {
  irs::byte_type buf[irs::numeric_utils::kNumericTermMaxSize];
  return irs::bstring{irs::numeric_utils::EncodeNumericTerm(buf, value)};
}

// Stable per-name field ids, sourced from `tests::FieldIdFor` so the
// shared JSON factories and these tests agree on which id a name maps to.
inline constexpr irs::field_id kSeqId = tests::FieldIdFor("seq");
inline constexpr irs::field_id kNameId = tests::FieldIdFor("name");
inline constexpr irs::field_id kSameId = tests::FieldIdFor("same");
inline constexpr irs::field_id kDuplicatedId = tests::FieldIdFor("duplicated");
inline constexpr irs::field_id kDocBytesId = tests::FieldIdFor("doc_bytes");
inline constexpr irs::field_id kDocDoubleId = tests::FieldIdFor("doc_double");
inline constexpr irs::field_id kDocFloatId = tests::FieldIdFor("doc_float");
inline constexpr irs::field_id kDocIntId = tests::FieldIdFor("doc_int");
inline constexpr irs::field_id kDocLongId = tests::FieldIdFor("doc_long");
inline constexpr auto kNumeric = irs::NumericLayout::kNumbers;
inline constexpr irs::field_id kDocStringId = tests::FieldIdFor("doc_string");
inline constexpr irs::field_id kDocTextId = tests::FieldIdFor("doc_text");
inline constexpr irs::field_id kFooId = tests::FieldIdFor("foo");
inline constexpr irs::field_id kAnotherColumnId =
  tests::FieldIdFor("another_column");

using tests::FieldIdFor;

tests::Terms MakeByTerm(std::string_view name, std::string_view value) {
  return {FieldIdFor(name), {std::string{value}}};
}

tests::IndexDir MemoryDir() {
  return {irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
}

irs::WrittenSegment MergeAll(const tests::IndexDir& dir,
                             std::span<const irs::SegmentView> segments,
                             const irs::SegmentWriterOptions& options,
                             irs::MergeProfile* profile = nullptr) {
  auto doc_map = irs::MakeMergeDocMap(segments);
  const tests::merge::MergeSession session{1};
  return irs::MergeSegments(session.Context(), dir.Directory(),
                            irs::NextSegmentId(dir.SegmentIds()), doc_map,
                            options, {}, profile)
    .value_or(irs::WrittenSegment{});
}

irs::WrittenSegment FlushInto(
  irs::MergeWriter& writer, const tests::IndexDir& dir,
  const irs::MergeWriter::FlushProgress& progress = {}) {
  const tests::merge::MergeSession session{1};
  return writer
    .Flush(session.Context(), irs::NextSegmentId(dir.SegmentIds()), progress)
    .value_or(irs::WrittenSegment{});
}

}  // namespace
namespace tests {

template<typename T, typename H>
void ValidateTerms(
  const irs::SegmentView& segment, const irs::TermReader& terms,
  uint64_t doc_count, const irs::bytes_view& min, const irs::bytes_view& max,
  size_t term_size, irs::IndexFeatures index_features,
  std::unordered_map<T, std::unordered_set<irs::doc_id_t>, H>& expected_terms,
  size_t* frequency = nullptr, std::vector<uint32_t>* position = nullptr) {
  ASSERT_EQ(doc_count, terms.docs_count());
  ASSERT_EQ((max), (terms.max)());
  ASSERT_EQ((min), (terms.min)());
  ASSERT_EQ(term_size, terms.size());
  ASSERT_EQ(index_features, terms.meta().index_features);

  for (auto term_itr = terms.iterator(); term_itr->next();) {
    auto itr = expected_terms.find(static_cast<T>(term_itr->value()));

    ASSERT_NE(expected_terms.end(), itr);

    for (auto docs_itr =
           tests::MaskPostings(segment, terms, term_itr->cookie(),
                               index_features, term_itr->positions());
         !irs::doc_limits::eof(docs_itr->Next());) {
      ASSERT_EQ(1, itr->second.erase(docs_itr->Value()));

      if (frequency) {
        ASSERT_EQ(*frequency, docs_itr->GetFreq());
      }

      if (position) {
        auto* docs_itr_pos = docs_itr->Positions();
        ASSERT_TRUE(docs_itr_pos);

        for (auto pos : *position) {
          ASSERT_TRUE(docs_itr_pos->next());
          ASSERT_EQ(pos, docs_itr_pos->value());
        }

        ASSERT_FALSE(docs_itr_pos->next());
      }
    }

    ASSERT_TRUE(itr->second.empty());
    expected_terms.erase(itr);
  }

  ASSERT_TRUE(expected_terms.empty());
}

}  // namespace tests

using namespace tests;

struct MergeWriterTestCase : public tests::DirectoryTestCaseBase {
  void EnsureDocBlocksNotMixed();
};

void MergeWriterTestCase::EnsureDocBlocksNotMixed() {
  auto insert_documents = [](irs::SegmentSession& ctx, irs::doc_id_t seed,
                             irs::doc_id_t count) {
    for (; seed < count; ++seed) {
      auto doc = ctx.Insert();
      tests::StringField foo{"foo", "bar"};
      foo.id = kFooId;
      tests::InsertField(doc, foo);
      tests::StringField seq{"seq", std::to_string(seed)};
      seq.id = kSeqId;
      irs::tests::StoreFieldAt(*doc.Columns(), kSeqId, doc.DocId(), seq);
    }
  };

  tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};

  {
    auto segment0 = dir.Session();
    insert_documents(segment0, 0, 10);
    auto segment1 = dir.Session();
    insert_documents(segment1, 10, 20);
    auto segment2 = dir.Session();
    insert_documents(segment2, 20, 30);
    // Hold all three batches open simultaneously so each lands in its own
    // segment, then commit (reverse order matches prior destruction order).
    dir.Commit(segment2);
    dir.Commit(segment1);
    dir.Commit(segment0);
  }

  auto reader = dir.Read();

  ASSERT_EQ(3, reader.size());
  for (auto& segment : reader) {
    ASSERT_EQ(10, segment.Docs());
    ASSERT_EQ(10, segment.LiveDocs());
  }

  // Segments:
  // 0: 1..10
  // 1: 11..20
  // 2: 21..30
  const irs::index_utils::CompactionCount compact_all;
  dir.Merge(irs::index_utils::MakePolicy(compact_all));

  reader = dir.Read();

  ASSERT_EQ(1, reader.size());
  auto& segment = reader[0];
  ASSERT_EQ(30, segment.Docs());
  ASSERT_EQ(30, segment.LiveDocs());

  const irs::doc_id_t docs_count = segment.Docs();
  const auto* col = segment.Column(kSeqId);
  ASSERT_NE(nullptr, col);
  irs::tests::BlobPointReader values{segment, *col};

  ptrdiff_t prev = -1;
  for (irs::doc_id_t i = 0; i < docs_count; ++i) {
    SCOPED_TRACE(testing::Message("Doc id ") << i);
    const auto doc = i;

    const auto bytes = values.Get(doc);
    auto* p = bytes.data();
    const auto len = irs::vread<uint32_t>(p);
    const auto str_seq =
      static_cast<std::string>(irs::ViewCast<char>(irs::bytes_view{p, len}));
    const auto seq = atoi(str_seq.data());

    if (0 == (i % 10)) {
      ASSERT_EQ(0, seq % 10);
    } else {
      ASSERT_LT(prev, seq);
      ASSERT_NE(0, seq % 10);
    }

    prev = seq;
  }
}

TEST_P(MergeWriterTestCase, test_merge_writer_add_segments) {
  tests::IndexDir data_dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};

  // populate directory
  {
    tests::JsonDocGenerator gen(TestBase::resource("simple_sequential_33.json"),
                                &tests::GenericJsonFieldFactory);
    std::vector<const tests::Document*> docs;
    docs.reserve(33);

    for (size_t i = 0; i < 33; ++i) {
      docs.emplace_back(gen.next());
    }

    auto writer = data_dir.Session();

    for (auto* doc : docs) {
      ASSERT_NE(nullptr, doc);
      ASSERT_TRUE(Insert(writer, doc->indexed.begin(), doc->indexed.end()));
      data_dir.Commit(writer);  // create segmentN
    }
  }

  auto reader = data_dir.Read();

  ASSERT_EQ(33, reader.size());

  // merge 33 segments to writer (segments > 32 to trigger GCC 8.2.0 optimizer
  // bug)
  {
    tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    const irs::SegmentWriterOptions options{};
    irs::MergeWriter writer(dir.Directory(), options);
    writer.Reset(reader);

    const auto merged_segment = FlushInto(writer, dir);
    ASSERT_NE(nullptr, merged_segment.segment);

    const auto segment_view = merged_segment.View();
    const auto* segment = &segment_view;
    ASSERT_EQ(33, segment->Docs());
    ASSERT_EQ(33, segment->Field(kNameId)->docs_count());
    ASSERT_EQ(33, segment->Field(kSeqId, kNumeric)->docs_count());
    ASSERT_EQ(33, segment->Field(kSameId)->docs_count());
    ASSERT_EQ(13, segment->Field(kDuplicatedId)->docs_count());
  }
}

TEST_P(MergeWriterTestCase, MergeReportsStepTimes) {
  tests::IndexDir data_dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
  {
    tests::JsonDocGenerator gen(TestBase::resource("simple_sequential_33.json"),
                                &tests::GenericJsonFieldFactory);
    for (size_t i = 0; i < 4; ++i) {
      const auto* doc = gen.next();
      ASSERT_NE(nullptr, doc);
      auto writer = data_dir.Session();
      ASSERT_TRUE(Insert(writer, doc->indexed.begin(), doc->indexed.end()));
      data_dir.Commit(writer);
    }
  }
  const auto reader = data_dir.Read();
  ASSERT_EQ(4, reader.size());

  tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
  irs::MergeProfile profile;
  ASSERT_TRUE(MergeAll(dir, reader, {}, &profile).segment);

  uint64_t sum = 0;
  for (size_t step = 0; step < irs::kMergeStepCount; ++step) {
    const auto id = static_cast<irs::MergeStep>(step);
    SCOPED_TRACE(irs::SnakeCaseName(id));
    if (id == irs::MergeStep::Columns || id == irs::MergeStep::Ann) {
      EXPECT_EQ(0, profile.Nanos(id));
    } else {
      EXPECT_GT(profile.Nanos(id), 0);
    }
    sum += profile.Nanos(id);
  }
  EXPECT_LE(sum, profile.TotalNanos());
}

TEST_P(MergeWriterTestCase, FieldsPastFourBillionTermsOpen) {
  if (!duckdb::FaultPoints::Arm("irs::term_dict::TotalTermFreqPast32Bits")) {
    GTEST_SKIP() << "built without fault injection";
  }
  absl::Cleanup remove = [] {
    duckdb::FaultPoints::Disarm("irs::term_dict::TotalTermFreqPast32Bits");
  };
  tests::Document doc;
  auto text = std::make_shared<tests::TextField<std::string_view>>(
    "doc_text", "quick brown fox", true);
  text->id = kDocTextId;
  doc.indexed.push_back(std::move(text));
  const auto dir = MemoryDir();
  {
    auto writer = dir.Session();
    ASSERT_TRUE(Insert(writer, doc.indexed.begin(), doc.indexed.end()));
    dir.Commit(writer);
  }
  std::move(remove).Invoke();
  const auto reader = dir.Reopen().Read();
  ASSERT_EQ(1, reader.size());
  const auto* field = reader[0].Field(kDocTextId);
  ASSERT_NE(nullptr, field);
  EXPECT_EQ((uint64_t{1} << 32) + 3, field->total_term_freq());
}

TEST_P(MergeWriterTestCase, test_merge_writer_flush_progress) {
  tests::IndexDir data_dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};

  // populate directory
  {
    tests::JsonDocGenerator gen(TestBase::resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    auto* doc1 = gen.next();
    auto* doc2 = gen.next();
    auto writer = data_dir.Session();
    ASSERT_TRUE(Insert(writer, doc1->indexed.begin(), doc1->indexed.end()));
    data_dir.Commit(writer);  // create segment0
    ASSERT_TRUE(Insert(writer, doc2->indexed.begin(), doc2->indexed.end()));
    data_dir.Commit(writer);  // create segment1
  }

  auto reader = data_dir.Read();

  ASSERT_EQ(2, reader.size());
  ASSERT_EQ(1, reader[0].Docs());
  ASSERT_EQ(1, reader[1].Docs());

  // test default progress (false)
  {
    tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    irs::MergeWriter::FlushProgress progress;
    const irs::SegmentWriterOptions options{};
    irs::MergeWriter writer(dir.Directory(), options);

    writer.Reset(reader);
    const auto merged_segment = FlushInto(writer, dir, progress);
    ASSERT_NE(nullptr, merged_segment.segment);

    ASSERT_NE(0, merged_segment.segment->Files().kinds);
    ASSERT_EQ(2, merged_segment.segment->Docs());
    ASSERT_EQ(2, merged_segment.View().LiveDocs());

    const auto segment_view = merged_segment.View();
    const auto* segment = &segment_view;
    ASSERT_EQ(2, segment->Docs());
  }

  // test always-false progress
  {
    tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    irs::MergeWriter::FlushProgress progress = []() -> bool { return false; };
    const irs::SegmentWriterOptions options{};
    irs::MergeWriter writer(dir.Directory(), options);

    writer.Reset(reader);
    ASSERT_EQ(nullptr, FlushInto(writer, dir, progress).segment);
  }

  std::atomic<size_t> progress_call_count{0};

  // test always-true progress
  {
    tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    irs::MergeWriter::FlushProgress progress =
      [&progress_call_count]() -> bool {
      ++progress_call_count;
      return true;
    };
    const irs::SegmentWriterOptions options{};
    irs::MergeWriter writer(dir.Directory(), options);

    writer.Reset(reader);
    const auto merged_segment = FlushInto(writer, dir, progress);
    ASSERT_NE(nullptr, merged_segment.segment);

    ASSERT_NE(0, merged_segment.segment->Files().kinds);
    ASSERT_EQ(2, merged_segment.segment->Docs());
    ASSERT_EQ(2, merged_segment.View().LiveDocs());

    const auto segment_view = merged_segment.View();
    const auto* segment = &segment_view;
    ASSERT_EQ(2, segment->Docs());
  }

  ASSERT_TRUE(
    progress_call_count);  // there should have been at least some calls

  // test limited-true progress
  for (size_t i = 1; i < progress_call_count;
       ++i) {  // +1 for pre-decrement in 'progress'
    absl::Mutex mutex;
    size_t call_count = i;
    tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    irs::MergeWriter::FlushProgress progress = [&mutex, &call_count]() -> bool {
      absl::MutexLock lock{&mutex};
      return call_count != 0 && --call_count != 0;
    };
    const irs::SegmentWriterOptions options{};
    irs::MergeWriter writer(dir.Directory(), options);
    writer.Reset(reader);
    ASSERT_EQ(nullptr, FlushInto(writer, dir, progress).segment);
    ASSERT_EQ(0, call_count);
  }
}

TEST_P(MergeWriterTestCase, test_merge_writer_field_features) {
  std::string field("doc_string");
  std::string data("string_data");
  tests::Document doc1;  // string
  tests::Document doc2;  // text

  {
    auto f = std::make_shared<tests::StringField>(field, data);
    f->id = kDocStringId;
    doc1.insert(std::move(f));
  }
  {
    auto f =
      std::make_shared<tests::TextField<std::string_view>>(field, data, true);
    f->id = kDocStringId;
    doc2.indexed.push_back(std::move(f));
  }

  ASSERT_TRUE(irs::IsSubsetOf(
    doc1.indexed.get_by_id<tests::StringField>(kDocStringId)
      ->GetIndexFeatures(),
    doc2.indexed.get_by_id<tests::TextField<std::string_view>>(kDocStringId)
      ->GetIndexFeatures()));
  ASSERT_FALSE(irs::IsSubsetOf(
    doc2.indexed.get_by_id<tests::TextField<std::string_view>>(kDocStringId)
      ->GetIndexFeatures(),
    doc1.indexed.get_by_id<tests::StringField>(kDocStringId)
      ->GetIndexFeatures()));

  tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};

  // populate directory
  {
    auto writer = dir.Session();
    ASSERT_TRUE(Insert(writer, doc1.indexed.begin(), doc1.indexed.end()));
    dir.Commit(writer);
    ASSERT_TRUE(Insert(writer, doc2.indexed.begin(), doc2.indexed.end()));
    dir.Commit(writer);
  }

  auto reader = dir.Read();

  ASSERT_EQ(2, reader.size());
  ASSERT_EQ(1, reader[0].Docs());
  ASSERT_EQ(1, reader[1].Docs());

  // test merge existing with feature subset (success)
  {
    std::array<irs::SegmentView, 2> segments{
      reader[1],  // assume 1 is segment with text field
      reader[0]   // assume 0 is segment with string field
    };

    const irs::SegmentWriterOptions options{};
    irs::MergeWriter writer(dir.Directory(), options);
    writer.Reset(segments);

    const auto merged_segment = FlushInto(writer, dir);
    ASSERT_NE(nullptr, merged_segment.segment);
  }

  // test merge existing with feature superset: succeeds with the
  // intersection of source features (Freq only; Offs+Pos drop on merge).
  {
    std::array<irs::SegmentView, 2> segments{
      reader[0],  // segment with string field (Freq)
      reader[1]   // segment with text field (Offs|Pos|Freq)
    };

    const irs::SegmentWriterOptions options{};
    irs::MergeWriter writer(dir.Directory(), options);
    writer.Reset(segments);

    const auto merged_segment = FlushInto(writer, dir);
    ASSERT_NE(nullptr, merged_segment.segment);
  }
}

TEST_P(MergeWriterTestCase, EnsureDocBlocksNotMixed) {
  EnsureDocBlocksNotMixed();
}

TEST_P(MergeWriterTestCase, test_merge_writer) {
  tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};

  irs::bstring bytes1;
  irs::bstring bytes2;
  irs::bstring bytes3;

  bytes1.append(irs::ViewCast<irs::byte_type>(std::string_view("bytes1_data")));
  bytes2.append(irs::ViewCast<irs::byte_type>(std::string_view("bytes2_data")));
  bytes3.append(irs::ViewCast<irs::byte_type>(std::string_view("bytes3_data")));

  constexpr irs::IndexFeatures kStringFieldFeatures =
    irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
  constexpr irs::IndexFeatures kTextFieldFeatures = irs::IndexFeatures::Freq |
                                                    irs::IndexFeatures::Pos |
                                                    irs::IndexFeatures::Offs;

  std::string string1;
  std::string string2;
  std::string string3;
  std::string string4;

  string1.append("string1_data");
  string2.append("string2_data");
  string3.append("string3_data");
  string4.append("string4_data");

  std::string text1;
  std::string text2;
  std::string text3;

  text1.append("text1_data");
  text2.append("text2_data");
  text3.append("text3_data");

  tests::Document doc1;
  tests::Document doc2;
  tests::Document doc3;
  tests::Document doc4;

  // norm for 'doc_bytes' in 'doc1': 4
  doc1.insert(std::make_shared<tests::BinaryField>());
  {
    auto& field = doc1.indexed.back<tests::BinaryField>();
    field.Name("doc_bytes");
    field.id = kDocBytesId;
    field.value(bytes1);
    field.index_features |= irs::IndexFeatures::Norm;
  }
  doc1.insert(std::make_shared<tests::BinaryField>());
  {
    auto& field = doc1.indexed.back<tests::BinaryField>();
    field.Name("doc_bytes");
    field.id = kDocBytesId;
    field.value(bytes1);
    field.index_features |= irs::IndexFeatures::Norm;
  }
  doc1.insert(std::make_shared<tests::BinaryField>());
  {
    auto& field = doc1.indexed.back<tests::BinaryField>();
    field.Name("doc_bytes");
    field.id = kDocBytesId;
    field.value(bytes1);
    field.index_features |= irs::IndexFeatures::Norm;
  }
  doc1.insert(std::make_shared<tests::BinaryField>());
  {
    auto& field = doc1.indexed.back<tests::BinaryField>();
    field.Name("doc_bytes");
    field.id = kDocBytesId;
    field.value(bytes1);
    field.index_features |= irs::IndexFeatures::Norm;
  }

  // do not track norms for 'doc_bytes' in 'doc2' explicitly,
  // but norms are already tracked for 'doc_bytes' field
  doc2.insert(std::make_shared<tests::BinaryField>());
  {
    auto& field = doc2.indexed.back<tests::BinaryField>();
    field.Name("doc_bytes");
    field.id = kDocBytesId;
    field.value(bytes2);
  }
  doc2.insert(std::make_shared<tests::BinaryField>());
  {
    auto& field = doc2.indexed.back<tests::BinaryField>();
    field.Name("doc_bytes");
    field.id = kDocBytesId;
    field.value(bytes2);
  }

  // norm for 'doc_bytes' in 'doc3' : 3
  doc3.insert(std::make_shared<tests::BinaryField>());
  {
    auto& field = doc3.indexed.back<tests::BinaryField>();
    field.Name("doc_bytes");
    field.id = kDocBytesId;
    field.value(bytes3);
    field.index_features |= irs::IndexFeatures::Norm;
  }
  doc3.insert(std::make_shared<tests::BinaryField>());
  {
    auto& field = doc3.indexed.back<tests::BinaryField>();
    field.Name("doc_bytes");
    field.id = kDocBytesId;
    field.value(bytes3);
    field.index_features |= irs::IndexFeatures::Norm;
  }
  doc3.insert(std::make_shared<tests::BinaryField>());
  {
    auto& field = doc3.indexed.back<tests::BinaryField>();
    field.Name("doc_bytes");
    field.id = kDocBytesId;
    field.value(bytes3);
    field.index_features |= irs::IndexFeatures::Norm;
  }

  doc1.insert(std::make_shared<tests::DoubleField>());
  {
    auto& field = doc1.indexed.back<tests::DoubleField>();
    field.Name("doc_double");
    field.id = kDocDoubleId;
    field.value(2.718281828 * 1);
  }
  doc2.insert(std::make_shared<tests::DoubleField>());
  {
    auto& field = doc2.indexed.back<tests::DoubleField>();
    field.Name("doc_double");
    field.id = kDocDoubleId;
    field.value(2.718281828 * 2);
  }
  doc3.insert(std::make_shared<tests::DoubleField>());
  {
    auto& field = doc3.indexed.back<tests::DoubleField>();
    field.Name("doc_double");
    field.id = kDocDoubleId;
    field.value(2.718281828 * 3);
  }
  doc1.insert(std::make_shared<tests::FloatField>());
  {
    auto& field = doc1.indexed.back<tests::FloatField>();
    field.Name("doc_float");
    field.id = kDocFloatId;
    field.value(3.1415926535f * 1);
  }
  doc2.insert(std::make_shared<tests::FloatField>());
  {
    auto& field = doc2.indexed.back<tests::FloatField>();
    field.Name("doc_float");
    field.id = kDocFloatId;
    field.value(3.1415926535f * 2);
  }
  doc3.insert(std::make_shared<tests::FloatField>());
  {
    auto& field = doc3.indexed.back<tests::FloatField>();
    field.Name("doc_float");
    field.id = kDocFloatId;
    field.value(3.1415926535f * 3);
  }
  doc1.insert(std::make_shared<tests::IntField>());
  {
    auto& field = doc1.indexed.back<tests::IntField>();
    field.Name("doc_int");
    field.id = kDocIntId;
    field.value(42 * 1);
  }
  doc2.insert(std::make_shared<tests::IntField>());
  {
    auto& field = doc2.indexed.back<tests::IntField>();
    field.Name("doc_int");
    field.id = kDocIntId;
    field.value(42 * 2);
  }
  doc3.insert(std::make_shared<tests::IntField>());
  {
    auto& field = doc3.indexed.back<tests::IntField>();
    field.Name("doc_int");
    field.id = kDocIntId;
    field.value(42 * 3);
  }
  doc1.insert(std::make_shared<tests::LongField>());
  {
    auto& field = doc1.indexed.back<tests::LongField>();
    field.Name("doc_long");
    field.id = kDocLongId;
    field.value(12345 * 1);
  }
  doc2.insert(std::make_shared<tests::LongField>());
  {
    auto& field = doc2.indexed.back<tests::LongField>();
    field.Name("doc_long");
    field.id = kDocLongId;
    field.value(12345 * 2);
  }
  doc3.insert(std::make_shared<tests::LongField>());
  {
    auto& field = doc3.indexed.back<tests::LongField>();
    field.Name("doc_long");
    field.id = kDocLongId;
    field.value(12345 * 3);
  }
  {
    auto f1 = std::make_shared<tests::StringField>("doc_string", string1);
    f1->id = kDocStringId;
    doc1.insert(std::move(f1));
    auto f2 = std::make_shared<tests::StringField>("doc_string", string2);
    f2->id = kDocStringId;
    doc2.insert(std::move(f2));
    auto f3 = std::make_shared<tests::StringField>("doc_string", string3);
    f3->id = kDocStringId;
    doc3.insert(std::move(f3));
    auto f4 = std::make_shared<tests::StringField>("doc_string", string4);
    f4->id = kDocStringId;
    doc4.insert(std::move(f4));
  }
  {
    auto t1 = std::make_shared<tests::TextField<std::string_view>>("doc_text",
                                                                   text1, true);
    t1->id = kDocTextId;
    doc1.indexed.push_back(std::move(t1));
    auto t2 = std::make_shared<tests::TextField<std::string_view>>("doc_text",
                                                                   text2, true);
    t2->id = kDocTextId;
    doc2.indexed.push_back(std::move(t2));
    auto t3 = std::make_shared<tests::TextField<std::string_view>>("doc_text",
                                                                   text3, true);
    t3->id = kDocTextId;
    doc3.indexed.push_back(std::move(t3));
  }

  auto opts = tests::IndexOptions{};

  // populate directory
  {
    auto query_doc4 = MakeByTerm("doc_string", "string4_data");
    auto writer = dir.Session(std::move(opts));

    ASSERT_TRUE(Insert(writer, doc1.indexed.begin(), doc1.indexed.end()));
    ASSERT_TRUE(Insert(writer, doc2.indexed.begin(), doc2.indexed.end()));
    dir.Commit(writer);
    ASSERT_TRUE(Insert(writer, doc3.indexed.begin(), doc3.indexed.end()));
    ASSERT_TRUE(Insert(writer, doc4.indexed.begin(), doc4.indexed.end()));
    dir.Commit(writer);
    tests::Remove(dir, std::move(query_doc4));
    dir.Commit(writer);
  }

  auto docs_count = [](const irs::SegmentView& segment, irs::field_id field,
                       irs::DictRef dict = irs::StringLayout::kStrings) {
    const auto* reader = segment.Field(field, dict);
    return reader ? reader->docs_count() : 0;
  };

  auto reader = dir.Read();

  ASSERT_EQ(2, reader.size());
  ASSERT_EQ(2, reader[0].Docs());
  ASSERT_EQ(2, reader[1].Docs());

  // validate initial data (segment 0)
  {
    auto& segment = reader[0];
    ASSERT_EQ(2, segment.Docs());

    {
      ASSERT_EQ(7, segment.FieldIds().size());
    }

    // validate bytes field
    {
      auto terms = segment.Field(kDocBytesId);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features =
        tests::BinaryField().GetIndexFeatures() | irs::IndexFeatures::Norm;
      std::unordered_map<irs::bytes_view, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bytes_view>>
        expected_terms;

      expected_terms[irs::ViewCast<irs::byte_type>(
                       std::string_view("bytes1_data"))]
        .emplace(0);
      expected_terms[irs::ViewCast<irs::byte_type>(
                       std::string_view("bytes2_data"))]
        .emplace(1);

      ASSERT_EQ(2, docs_count(segment, kDocBytesId));

      ASSERT_EQ(features, field.index_features);
      ValidateTerms(segment, *terms, 2, bytes1, bytes2, 2, features,
                    expected_terms);

      // norm
      {
        ASSERT_TRUE(irs::field_limits::valid(field.norm));

        const auto norms = segment.Norms(field.norm);
        ASSERT_NE(nullptr, norms);

        std::unordered_map<uint32_t, irs::doc_id_t> expected_values{{4, 0},
                                                                    {2, 1}};
        const auto& reader = norms;
        for (irs::doc_id_t doc = irs::doc_limits::kMin; doc < 2; ++doc) {
          const auto actual_value = reader->Get(doc);
          auto it = expected_values.find(actual_value);
          ASSERT_NE(expected_values.end(), it);
          ASSERT_EQ(doc, it->second);
          expected_values.erase(it);
        }
        ASSERT_TRUE(expected_values.empty());
      }
    }

    // validate double field
    {
      auto terms = segment.Field(kDocDoubleId, kNumeric);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = tests::DoubleField().GetIndexFeatures();
      const auto max_term = NumericTerm((double)(2.718281828 * 2));
      const auto min_term = NumericTerm((double)(2.718281828 * 1));
      std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bstring>>
        expected_terms;

      expected_terms[min_term].emplace(0);
      expected_terms[max_term].emplace(1);

      ASSERT_EQ(2, docs_count(segment, kDocDoubleId, kNumeric));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 2, min_term, max_term, 2, features,
                    expected_terms);
    }

    // validate float field
    {
      auto terms = segment.Field(kDocFloatId, kNumeric);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = tests::FloatField().GetIndexFeatures();
      const auto max_term = NumericTerm((float)(3.1415926535 * 2));
      const auto min_term = NumericTerm((float)(3.1415926535 * 1));
      std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bstring>>
        expected_terms;

      expected_terms[min_term].emplace(0);
      expected_terms[max_term].emplace(1);

      ASSERT_EQ(2, docs_count(segment, kDocFloatId, kNumeric));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 2, min_term, max_term, 2, features,
                    expected_terms);
    }

    // validate int field
    {
      auto terms = segment.Field(kDocIntId, kNumeric);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = tests::IntField().GetIndexFeatures();
      const auto max_term = NumericTerm(42 * 2);
      const auto min_term = NumericTerm(42 * 1);
      std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bstring>>
        expected_terms;

      expected_terms[min_term].emplace(0);
      expected_terms[max_term].emplace(1);

      ASSERT_EQ(2, docs_count(segment, kDocIntId, kNumeric));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 2, min_term, max_term, 2, features,
                    expected_terms);
    }

    // validate long field
    {
      auto terms = segment.Field(kDocLongId, kNumeric);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = tests::LongField().GetIndexFeatures();
      const auto max_term = NumericTerm((int64_t)12345 * 2);
      const auto min_term = NumericTerm((int64_t)12345 * 1);
      std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bstring>>
        expected_terms;

      expected_terms[min_term].emplace(0);
      expected_terms[max_term].emplace(1);

      ASSERT_EQ(2, docs_count(segment, kDocLongId, kNumeric));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 2, min_term, max_term, 2, features,
                    expected_terms);
    }

    // validate string field
    {
      auto terms = segment.Field(kDocStringId);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = kStringFieldFeatures;
      size_t frequency = 1;
      std::vector<uint32_t> position = {irs::pos_limits::min()};
      std::unordered_map<irs::bytes_view, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bytes_view>>
        expected_terms;

      expected_terms[irs::ViewCast<irs::byte_type>(
                       std::string_view("string1_data"))]
        .emplace(0);
      expected_terms[irs::ViewCast<irs::byte_type>(
                       std::string_view("string2_data"))]
        .emplace(1);

      ASSERT_EQ(2, docs_count(segment, kDocStringId));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 2,
                    irs::ViewCast<irs::byte_type>(std::string_view(string1)),
                    irs::ViewCast<irs::byte_type>(std::string_view(string2)), 2,
                    features, expected_terms, &frequency, &position);
    }

    // validate text field
    {
      auto terms = segment.Field(kDocTextId);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = kTextFieldFeatures;
      size_t frequency = 1;
      std::vector<uint32_t> position = {irs::pos_limits::min()};
      std::unordered_map<irs::bytes_view, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bytes_view>>
        expected_terms;

      expected_terms[irs::ViewCast<irs::byte_type>(
                       std::string_view("text1_data"))]
        .emplace(0);
      expected_terms[irs::ViewCast<irs::byte_type>(
                       std::string_view("text2_data"))]
        .emplace(1);

      ASSERT_EQ(2, docs_count(segment, kDocTextId));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 2,
                    irs::ViewCast<irs::byte_type>(std::string_view(text1)),
                    irs::ViewCast<irs::byte_type>(std::string_view(text2)), 2,
                    features, expected_terms, &frequency, &position);
    }
  }

  // validate initial data (segment 1)
  {
    auto& segment = reader[1];
    ASSERT_EQ(2, segment.Docs());

    {
      ASSERT_EQ(7, segment.FieldIds().size());
    }

    // validate bytes field
    {
      auto terms = segment.Field(kDocBytesId);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features =
        tests::BinaryField().GetIndexFeatures() | irs::IndexFeatures::Norm;
      std::unordered_map<irs::bytes_view, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bytes_view>>
        expected_terms;
      expected_terms[irs::ViewCast<irs::byte_type>(
                       std::string_view("bytes3_data"))]
        .emplace(0);

      ASSERT_EQ(1, docs_count(segment, kDocBytesId));
      ASSERT_TRUE(irs::field_limits::valid(field.norm));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 1, bytes3, bytes3, 1, features,
                    expected_terms);

      {
        ASSERT_TRUE(irs::field_limits::valid(field.norm));

        const auto norms = segment.Norms(field.norm);
        ASSERT_NE(nullptr, norms);

        ASSERT_EQ(3u, norms->Get(irs::doc_limits::kMin));
      }
    }

    // validate double field
    {
      auto terms = segment.Field(kDocDoubleId, kNumeric);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = tests::DoubleField().GetIndexFeatures();
      const auto max_term = NumericTerm((double)(2.718281828 * 3));
      const auto min_term = NumericTerm((double)(2.718281828 * 3));
      std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bstring>>
        expected_terms;

      expected_terms[min_term].emplace(0);

      ASSERT_EQ(1, docs_count(segment, kDocDoubleId, kNumeric));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 1, min_term, max_term, 1, features,
                    expected_terms);
    }

    // validate float field
    {
      auto terms = segment.Field(kDocFloatId, kNumeric);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = tests::FloatField().GetIndexFeatures();
      const auto max_term = NumericTerm((float)(3.1415926535 * 3));
      const auto min_term = NumericTerm((float)(3.1415926535 * 3));
      std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bstring>>
        expected_terms;

      expected_terms[min_term].emplace(0);

      ASSERT_EQ(1, docs_count(segment, kDocFloatId, kNumeric));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 1, min_term, max_term, 1, features,
                    expected_terms);
    }

    // validate int field
    {
      auto terms = segment.Field(kDocIntId, kNumeric);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = tests::IntField().GetIndexFeatures();
      const auto max_term = NumericTerm(42 * 3);
      const auto min_term = NumericTerm(42 * 3);
      std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bstring>>
        expected_terms;

      expected_terms[min_term].emplace(0);

      ASSERT_EQ(1, docs_count(segment, kDocIntId, kNumeric));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 1, min_term, max_term, 1, features,
                    expected_terms);
    }

    // validate long field
    {
      auto terms = segment.Field(kDocLongId, kNumeric);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = tests::LongField().GetIndexFeatures();
      const auto max_term = NumericTerm((int64_t)12345 * 3);
      const auto min_term = NumericTerm((int64_t)12345 * 3);
      std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bstring>>
        expected_terms;

      expected_terms[min_term].emplace(0);

      ASSERT_EQ(1, docs_count(segment, kDocLongId, kNumeric));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 1, min_term, max_term, 1, features,
                    expected_terms);
    }

    // validate string field
    {
      auto terms = segment.Field(kDocStringId);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = kStringFieldFeatures;
      size_t frequency = 1;
      std::vector<uint32_t> position = {irs::pos_limits::min()};
      std::unordered_map<irs::bytes_view, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bytes_view>>
        expected_terms;

      expected_terms[irs::ViewCast<irs::byte_type>(
                       std::string_view("string3_data"))]
        .emplace(0);
      expected_terms[irs::ViewCast<irs::byte_type>(
        std::string_view("string4_data"))];

      ASSERT_EQ(2, docs_count(segment, kDocStringId));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 2,
                    irs::ViewCast<irs::byte_type>(std::string_view(string3)),
                    irs::ViewCast<irs::byte_type>(std::string_view(string4)), 2,
                    features, expected_terms, &frequency, &position);
    }

    // validate text field
    {
      auto terms = segment.Field(kDocTextId);
      ASSERT_NE(nullptr, terms);
      auto& field = terms->meta();
      auto features = kTextFieldFeatures;
      size_t frequency = 1;
      std::vector<uint32_t> position = {irs::pos_limits::min()};
      std::unordered_map<irs::bytes_view, std::unordered_set<irs::doc_id_t>,
                         absl::Hash<irs::bytes_view>>
        expected_terms;

      expected_terms[irs::ViewCast<irs::byte_type>(
                       std::string_view("text3_data"))]
        .emplace(0);

      ASSERT_EQ(1, docs_count(segment, kDocTextId));
      ASSERT_EQ(features, field.index_features);
      ASSERT_NE(nullptr, terms);
      ValidateTerms(segment, *terms, 1,
                    irs::ViewCast<irs::byte_type>(std::string_view(text3)),
                    irs::ViewCast<irs::byte_type>(std::string_view(text3)), 1,
                    features, expected_terms, &frequency, &position);
    }
  }

  const auto field_options = tests::FieldOptions();
  const irs::SegmentWriterOptions options{
    .field_options = field_options.get(),
  };
  irs::MergeWriter writer(dir.Directory(), options);
  writer.Reset(reader);
  const auto merged_segment = FlushInto(writer, dir);
  ASSERT_NE(nullptr, merged_segment.segment);

  const auto segment_view = merged_segment.View();
  const auto* segment = &segment_view;

  ASSERT_EQ(3, segment->Docs());  // doc4 removed during merge

  {
    ASSERT_EQ(7, segment->FieldIds().size());
  }

  // validate bytes field
  {
    auto terms = segment->Field(kDocBytesId);
    ASSERT_NE(nullptr, terms);
    auto& field = terms->meta();
    auto features =
      tests::BinaryField().GetIndexFeatures() | irs::IndexFeatures::Norm;
    std::unordered_map<irs::bytes_view, std::unordered_set<irs::doc_id_t>,
                       absl::Hash<irs::bytes_view>>
      expected_terms;

    expected_terms[irs::ViewCast<irs::byte_type>(
                     std::string_view("bytes1_data"))]
      .emplace(0);
    expected_terms[irs::ViewCast<irs::byte_type>(
                     std::string_view("bytes2_data"))]
      .emplace(1);
    expected_terms[irs::ViewCast<irs::byte_type>(
                     std::string_view("bytes3_data"))]
      .emplace(2);

    ASSERT_EQ(3, docs_count(*segment, kDocBytesId));
    ASSERT_EQ(features, field.index_features);
    ASSERT_NE(nullptr, terms);
    ValidateTerms(*segment, *terms, 3, bytes1, bytes3, 3, features,
                  expected_terms);

    {
      ASSERT_TRUE(irs::field_limits::valid(field.norm));

      const auto norms = segment->Norms(field.norm);
      ASSERT_NE(nullptr, norms);

      std::unordered_map<uint32_t, irs::doc_id_t> expected_values{
        {4, 0},  // norm value for 'doc_bytes' in 'doc1'
        {2, 1},  // norm value for 'doc_bytes' in 'doc2'
        {3, 2},  // norm value for 'doc_bytes' in 'doc3'
      };
      const auto& reader = norms;
      for (irs::doc_id_t doc = irs::doc_limits::kMin; doc < 3; ++doc) {
        const auto actual_value = reader->Get(doc);
        auto it = expected_values.find(actual_value);
        ASSERT_NE(expected_values.end(), it);
        ASSERT_EQ(doc, it->second);
        expected_values.erase(it);
      }
      ASSERT_TRUE(expected_values.empty());
    }
  }

  // validate double field
  {
    auto terms = segment->Field(kDocDoubleId, kNumeric);
    ASSERT_NE(nullptr, terms);
    auto& field = terms->meta();
    auto features = tests::DoubleField().GetIndexFeatures();
    const auto max_term = NumericTerm((double)(2.718281828 * 3));
    const auto min_term = NumericTerm((double)(2.718281828 * 1));
    std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                       absl::Hash<irs::bstring>>
      expected_terms;

    expected_terms[min_term].emplace(0);
    expected_terms[NumericTerm((double)(2.718281828 * 2))].emplace(1);
    expected_terms[max_term].emplace(2);

    ASSERT_EQ(3, docs_count(*segment, kDocDoubleId, kNumeric));
    ASSERT_EQ(features, field.index_features);
    ASSERT_NE(nullptr, terms);
    ValidateTerms(*segment, *terms, 3, min_term, max_term, 3, features,
                  expected_terms);
  }

  // validate float field
  {
    auto terms = segment->Field(kDocFloatId, kNumeric);
    ASSERT_NE(nullptr, terms);
    auto& field = terms->meta();
    auto features = tests::FloatField().GetIndexFeatures();
    const auto max_term = NumericTerm((float)(3.1415926535 * 3));
    const auto min_term = NumericTerm((float)(3.1415926535 * 1));
    std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                       absl::Hash<irs::bstring>>
      expected_terms;

    expected_terms[min_term].emplace(0);
    expected_terms[NumericTerm((float)(3.1415926535 * 2))].emplace(1);
    expected_terms[max_term].emplace(2);

    ASSERT_EQ(3, docs_count(*segment, kDocFloatId, kNumeric));
    ASSERT_EQ(features, field.index_features);
    ASSERT_NE(nullptr, terms);
    ValidateTerms(*segment, *terms, 3, min_term, max_term, 3, features,
                  expected_terms);
  }

  // validate int field
  {
    auto terms = segment->Field(kDocIntId, kNumeric);
    ASSERT_NE(nullptr, terms);
    auto& field = terms->meta();
    auto features = tests::IntField().GetIndexFeatures();
    const auto max_term = NumericTerm(42 * 3);
    const auto min_term = NumericTerm(42 * 1);
    std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                       absl::Hash<irs::bstring>>
      expected_terms;

    expected_terms[min_term].emplace(0);
    expected_terms[NumericTerm(42 * 2)].emplace(1);
    expected_terms[max_term].emplace(2);

    ASSERT_EQ(3, docs_count(*segment, kDocIntId, kNumeric));
    ASSERT_EQ(features, field.index_features);
    ASSERT_NE(nullptr, terms);
    ValidateTerms(*segment, *terms, 3, min_term, max_term, 3, features,
                  expected_terms);
  }

  // validate long field
  {
    auto terms = segment->Field(kDocLongId, kNumeric);
    ASSERT_NE(nullptr, terms);
    auto& field = terms->meta();
    auto features = tests::LongField().GetIndexFeatures();
    const auto max_term = NumericTerm((int64_t)12345 * 3);
    const auto min_term = NumericTerm((int64_t)12345 * 1);
    std::unordered_map<irs::bstring, std::unordered_set<irs::doc_id_t>,
                       absl::Hash<irs::bstring>>
      expected_terms;

    expected_terms[min_term].emplace(0);
    expected_terms[NumericTerm((int64_t)12345 * 2)].emplace(1);
    expected_terms[max_term].emplace(2);

    ASSERT_EQ(3, docs_count(*segment, kDocLongId, kNumeric));
    ASSERT_EQ(features, field.index_features);
    ASSERT_NE(nullptr, terms);
    ValidateTerms(*segment, *terms, 3, min_term, max_term, 3, features,
                  expected_terms);
  }

  // validate string field
  {
    auto terms = segment->Field(kDocStringId);
    ASSERT_NE(nullptr, terms);
    auto& field = terms->meta();
    auto features = kStringFieldFeatures;
    size_t frequency = 1;
    std::vector<uint32_t> position = {irs::pos_limits::min()};
    std::unordered_map<irs::bytes_view, std::unordered_set<irs::doc_id_t>,
                       absl::Hash<irs::bytes_view>>
      expected_terms;

    expected_terms[irs::ViewCast<irs::byte_type>(
                     std::string_view("string1_data"))]
      .emplace(0);
    expected_terms[irs::ViewCast<irs::byte_type>(
                     std::string_view("string2_data"))]
      .emplace(1);
    expected_terms[irs::ViewCast<irs::byte_type>(
                     std::string_view("string3_data"))]
      .emplace(2);

    ASSERT_EQ(3, docs_count(*segment, kDocStringId));
    ASSERT_EQ(features, field.index_features);
    ASSERT_NE(nullptr, terms);
    ValidateTerms(*segment, *terms, 3,
                  irs::ViewCast<irs::byte_type>(std::string_view(string1)),
                  irs::ViewCast<irs::byte_type>(std::string_view(string3)), 3,
                  features, expected_terms, &frequency, &position);
  }

  // validate text field
  {
    auto terms = segment->Field(kDocTextId);
    ASSERT_NE(nullptr, terms);
    auto& field = terms->meta();
    auto features = kTextFieldFeatures;
    size_t frequency = 1;
    std::vector<uint32_t> position = {irs::pos_limits::min()};
    std::unordered_map<irs::bytes_view, std::unordered_set<irs::doc_id_t>,
                       absl::Hash<irs::bytes_view>>
      expected_terms;

    expected_terms[irs::ViewCast<irs::byte_type>(
                     std::string_view("text1_data"))]
      .emplace(0);
    expected_terms[irs::ViewCast<irs::byte_type>(
                     std::string_view("text2_data"))]
      .emplace(1);
    expected_terms[irs::ViewCast<irs::byte_type>(
                     std::string_view("text3_data"))]
      .emplace(2);

    ASSERT_EQ(3, docs_count(*segment, kDocTextId));
    ASSERT_EQ(features, field.index_features);
    ASSERT_NE(nullptr, terms);
    ValidateTerms(*segment, *terms, 3,
                  irs::ViewCast<irs::byte_type>(std::string_view(text1)),
                  irs::ViewCast<irs::byte_type>(std::string_view(text3)), 3,
                  features, expected_terms, &frequency, &position);
  }
}

// Two segments carrying three cs columns (`doc_string`, `doc_int`,
// `doc_text`) over 4 docs total; the merge must keep all 4 docs and
// re-expose each column under a stable id. Per-doc payloads are
// distinct across the entire merged segment so we can cross-check
// rows by exact value, not just non-empty payload bytes. The merged
// column is iterated twice: once via VisitBlobColumn (streaming) and
// once via per-doc BlobPointReader (random-access).
TEST_P(MergeWriterTestCase, test_merge_writer_columns) {
  constexpr irs::field_id kStringId = kDocStringId;  // doc_string
  constexpr irs::field_id kIntId = kDocIntId;        // doc_int
  constexpr irs::field_id kTextId = kDocTextId;      // doc_text
  constexpr irs::field_id kUnusedId = 99;            // never registered
  tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};

  constexpr std::string_view kStrings[4] = {"string1_data", "string2_data",
                                            "string3_data", "string4_data"};
  constexpr int32_t kInts[4] = {42, 84, 126, 168};
  // Longer per-doc-distinct payloads to exercise variable-length blobs
  // across the merge -- not just short fixed-size rows. Each string is
  // unique across the whole merged segment so we can confirm row
  // ordering didn't get scrambled across sources.
  const std::array<std::string, 4> kTexts = {
    std::string{"text_payload_doc1_"} + std::string(64, 'a'),
    std::string{"text_payload_doc2_"} + std::string(96, 'b'),
    std::string{"text_payload_doc3_"} + std::string(128, 'c'),
    std::string{"text_payload_doc4_"} + std::string(160, 'd'),
  };

  // Insert 4 docs across 2 segments. Each doc writes the same 3 columns
  // under the same field_ids -- crucial: this is the cross-segment
  // id-stability invariant the merge depends on.
  {
    auto writer = dir.Session();
    {
      auto& seg = writer;
      for (size_t i = 0; i < 2; ++i) {
        auto doc = seg.Insert();
        tests::StringField s{"doc_string", std::string{kStrings[i]}};
        s.id = kStringId;
        tests::InsertField(doc, s);
        irs::tests::StoreFieldAt(*doc.Columns(), kStringId, doc.DocId(), s);
        tests::IntField n{"doc_int", kInts[i]};
        n.id = kIntId;
        tests::InsertField(doc, n);
        irs::tests::StoreFieldAt(*doc.Columns(), kIntId, doc.DocId(), n);
        tests::StringField t{"doc_text", kTexts[i]};
        t.id = kTextId;
        tests::InsertField(doc, t);
        irs::tests::StoreFieldAt(*doc.Columns(), kTextId, doc.DocId(), t);
      }
    }
    dir.Commit(writer);
    {
      auto& seg = writer;
      for (size_t i = 2; i < 4; ++i) {
        auto doc = seg.Insert();
        tests::StringField s{"doc_string", std::string{kStrings[i]}};
        s.id = kStringId;
        tests::InsertField(doc, s);
        irs::tests::StoreFieldAt(*doc.Columns(), kStringId, doc.DocId(), s);
        tests::IntField n{"doc_int", kInts[i]};
        n.id = kIntId;
        tests::InsertField(doc, n);
        irs::tests::StoreFieldAt(*doc.Columns(), kIntId, doc.DocId(), n);
        tests::StringField t{"doc_text", kTexts[i]};
        t.id = kTextId;
        tests::InsertField(doc, t);
        irs::tests::StoreFieldAt(*doc.Columns(), kTextId, doc.DocId(), t);
      }
    }
    dir.Commit(writer);
  }

  // Pre-merge source-segment verification: each of the two segments
  // carries exactly 2 docs and all three columns. Read every cell
  // (per-segment local doc ids start at doc_limits::kMin=1) and
  // cross-check the payload against what was written.
  {
    auto reader = dir.Read();
    ASSERT_EQ(2, reader.size());
    for (size_t s = 0; s < reader.size(); ++s) {
      SCOPED_TRACE(testing::Message("source segment ") << s);
      auto& segment = reader[s];
      ASSERT_EQ(2, segment.Docs());
      ASSERT_EQ(2, segment.LiveDocs());

      // Each segment must expose all three known column ids.
      const auto* str_col = segment.Column(kStringId);
      const auto* int_col = segment.Column(kIntId);
      const auto* text_col = segment.Column(kTextId);
      ASSERT_NE(nullptr, str_col);
      ASSERT_NE(nullptr, int_col);
      ASSERT_NE(nullptr, text_col);
      // Repeated lookups for the same id return the same column instance.
      ASSERT_EQ(str_col, segment.Column(kStringId));
      ASSERT_EQ(int_col, segment.Column(kIntId));
      ASSERT_EQ(text_col, segment.Column(kTextId));
      // No accidental extra column at an unrelated id.
      ASSERT_EQ(nullptr, segment.Column(kUnusedId));

      // Walk every doc in this segment with all three columns at once.
      irs::tests::BlobPointReader str_reader{segment, *str_col};
      irs::tests::BlobPointReader int_reader{segment, *int_col};
      irs::tests::BlobPointReader text_reader{segment, *text_col};

      for (size_t local = 0; local < 2; ++local) {
        const irs::doc_id_t doc = local;
        const size_t global = s * 2 + local;
        SCOPED_TRACE(testing::Message("doc ") << doc << " global=" << global);

        // doc_string blob: WriteStr layout (vread<uint32_t> length, then
        // raw bytes).
        const auto sb = str_reader.Get(doc);
        ASSERT_FALSE(sb.empty());
        {
          const auto* p = sb.data();
          const auto len = irs::vread<uint32_t>(p);
          EXPECT_EQ(kStrings[global],
                    (std::string_view{reinterpret_cast<const char*>(p), len}));
        }

        // doc_int blob: WriteZV32 layout. Decode via MemoryReader.
        const auto ib = int_reader.Get(doc);
        ASSERT_FALSE(ib.empty());
        {
          duckdb::MemoryReader in{ib};
          EXPECT_EQ(kInts[global], irs::ReadZV32(in));
        }

        // doc_text blob: WriteStr layout.
        const auto tb = text_reader.Get(doc);
        ASSERT_FALSE(tb.empty());
        {
          const auto* p = tb.data();
          const auto len = irs::vread<uint32_t>(p);
          EXPECT_EQ(kTexts[global],
                    (std::string_view{reinterpret_cast<const char*>(p), len}));
        }
      }
    }
  }

  // Merge both segments into a single one.
  {
    auto writer = dir.Session();
    dir.Merge(
      irs::index_utils::MakePolicy(irs::index_utils::CompactionCount{}));
    dir.Commit(writer);
  }

  auto merged_reader = dir.Read();
  ASSERT_EQ(1, merged_reader.size());
  auto& merged = merged_reader[0];
  ASSERT_EQ(4, merged.Docs());
  ASSERT_EQ(4, merged.LiveDocs());

  // All three columns must survive the merge under the same ids. Cache
  // the pointers up front so we can also verify cross-segment id
  // stability: each lookup is idempotent and returns the SAME instance.
  const auto* str_col = merged.Column(kStringId);
  const auto* int_col = merged.Column(kIntId);
  const auto* text_col = merged.Column(kTextId);
  ASSERT_NE(nullptr, str_col);
  ASSERT_NE(nullptr, int_col);
  ASSERT_NE(nullptr, text_col);
  ASSERT_EQ(str_col, merged.Column(kStringId));
  ASSERT_EQ(int_col, merged.Column(kIntId));
  ASSERT_EQ(text_col, merged.Column(kTextId));

  // No accidental extra column slots after the merge.
  ASSERT_EQ(nullptr, merged.Column(kUnusedId));
  ASSERT_EQ(nullptr, merged.Column(/*another-unused=*/77));

  // Pass 1 -- iterate over the merged column using VisitBlobColumn
  // (streaming walk). Collect rows into an unordered_map keyed by
  // exact payload so we can confirm every doc shows up exactly once
  // and the ordering is well-defined.
  {
    std::unordered_map<std::string, irs::doc_id_t> seen_strings;
    const bool ok = irs::tests::VisitBlobColumn(
      merged.Base().Reader(), *str_col,
      [&](irs::doc_id_t doc, irs::bytes_view payload) {
        const auto* p = payload.data();
        const auto len = irs::vread<uint32_t>(p);
        std::string v(reinterpret_cast<const char*>(p), len);
        return seen_strings.emplace(std::move(v), doc).second;
      });
    EXPECT_TRUE(ok);
    EXPECT_EQ(4u, seen_strings.size());
    for (const auto& s : kStrings) {
      auto it = seen_strings.find(std::string{s});
      EXPECT_NE(seen_strings.end(), it) << s;
    }

    std::unordered_map<int32_t, irs::doc_id_t> seen_ints;
    const bool ok_int = irs::tests::VisitBlobColumn(
      merged.Base().Reader(), *int_col,
      [&](irs::doc_id_t doc, irs::bytes_view payload) {
        duckdb::MemoryReader in{payload};
        return seen_ints.emplace(irs::ReadZV32(in), doc).second;
      });
    EXPECT_TRUE(ok_int);
    EXPECT_EQ(4u, seen_ints.size());
    for (const auto v : kInts) {
      auto it = seen_ints.find(v);
      EXPECT_NE(seen_ints.end(), it) << v;
    }

    std::unordered_map<std::string, irs::doc_id_t> seen_texts;
    const bool ok_text = irs::tests::VisitBlobColumn(
      merged.Base().Reader(), *text_col,
      [&](irs::doc_id_t doc, irs::bytes_view payload) {
        const auto* p = payload.data();
        const auto len = irs::vread<uint32_t>(p);
        std::string v(reinterpret_cast<const char*>(p), len);
        return seen_texts.emplace(std::move(v), doc).second;
      });
    EXPECT_TRUE(ok_text);
    EXPECT_EQ(4u, seen_texts.size());
    for (const auto& s : kTexts) {
      auto it = seen_texts.find(s);
      EXPECT_NE(seen_texts.end(), it) << s;
    }

    // Cross-column doc consistency: each doc id must report the same
    // (segment-global) payload under all three columns. We don't
    // assume merge order, so resolve doc -> source index by string
    // first.
    for (const auto& [s, doc] : seen_strings) {
      const auto it = std::find(std::begin(kStrings), std::end(kStrings), s);
      ASSERT_NE(std::end(kStrings), it);
      const size_t src = std::distance(std::begin(kStrings), it);
      auto ii = std::find_if(seen_ints.begin(), seen_ints.end(),
                             [&](const auto& kv) { return kv.second == doc; });
      ASSERT_NE(seen_ints.end(), ii);
      EXPECT_EQ(kInts[src], ii->first);
      auto ti = std::find_if(seen_texts.begin(), seen_texts.end(),
                             [&](const auto& kv) { return kv.second == doc; });
      ASSERT_NE(seen_texts.end(), ti);
      EXPECT_EQ(kTexts[src], ti->first);
    }
  }

  // Pass 2 -- walk every doc with per-doc BlobPointReader. This is the
  // random-access ("not cached") read path; the column must return the
  // same payload for the same doc id as we just saw in Pass 1.
  {
    irs::tests::BlobPointReader str_reader{merged, *str_col};
    irs::tests::BlobPointReader int_reader{merged, *int_col};
    irs::tests::BlobPointReader text_reader{merged, *text_col};

    std::set<std::string> walked_strings;
    std::set<int32_t> walked_ints;
    std::set<std::string> walked_texts;
    for (size_t i = 0; i < 4; ++i) {
      const irs::doc_id_t doc = i;
      SCOPED_TRACE(testing::Message("merged doc ") << doc);

      ASSERT_FALSE(str_reader.IsNull(doc));
      ASSERT_FALSE(int_reader.IsNull(doc));
      ASSERT_FALSE(text_reader.IsNull(doc));

      const auto sb = str_reader.Get(doc);
      ASSERT_FALSE(sb.empty());
      {
        const auto* p = sb.data();
        const auto len = irs::vread<uint32_t>(p);
        walked_strings.emplace(reinterpret_cast<const char*>(p), len);
      }

      const auto ib = int_reader.Get(doc);
      ASSERT_FALSE(ib.empty());
      {
        duckdb::MemoryReader in{ib};
        walked_ints.emplace(irs::ReadZV32(in));
      }

      const auto tb = text_reader.Get(doc);
      ASSERT_FALSE(tb.empty());
      {
        const auto* p = tb.data();
        const auto len = irs::vread<uint32_t>(p);
        walked_texts.emplace(reinterpret_cast<const char*>(p), len);
      }
    }
    EXPECT_EQ(4u, walked_strings.size());
    EXPECT_EQ(4u, walked_ints.size());
    EXPECT_EQ(4u, walked_texts.size());
    for (const auto& s : kStrings) {
      EXPECT_TRUE(walked_strings.contains(std::string{s})) << s;
    }
    for (const auto v : kInts) {
      EXPECT_TRUE(walked_ints.contains(v)) << v;
    }
    for (const auto& s : kTexts) {
      EXPECT_TRUE(walked_texts.contains(s)) << s;
    }
  }

  // Post-merge wrong-column lookups: not just kUnusedId but a few
  // adjacent-ish unused ids -- the column directory must be exact.
  EXPECT_EQ(nullptr, merged.Column(kUnusedId));
  EXPECT_EQ(nullptr, merged.Column(/*just-past-text=*/4));
  EXPECT_EQ(nullptr, merged.Column(/*far-out=*/1024));
}

// Three docs share doc_int + doc_string columns; the fourth doc has an
// exclusive `another_column`. Removing doc4 before compaction must
// either drop `another_column` from the merged segment or keep the
// slot with all-null rows -- in any case every surviving live doc must
// continue to read its doc_string + doc_int payload intact. Two
// sub-scenarios are exercised: a per-segment pre-merge walk of every
// (kStringId, kIntId) row, and a separate fresh-directory case where
// the removed doc does NOT drop any column (so 2 live docs survive
// and all 3 columns stay present).
TEST_P(MergeWriterTestCase, test_merge_writer_columns_remove) {
  constexpr irs::field_id kStringId = kDocStringId;
  constexpr irs::field_id kIntId = kDocIntId;
  constexpr irs::field_id kAnotherId = kAnotherColumnId;
  constexpr irs::field_id kUnusedId = 99;
  tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};

  constexpr std::string_view kStrings[4] = {"string1_data", "string2_data",
                                            "string3_data", "string4_data"};
  // Indexed by (doc - 1). The fourth doc (idx 3) has no int payload --
  // it carries another_column instead, which is what the remove drops.
  constexpr int32_t kInts[4] = {1 * 42, 2 * 42, 3 * 42, 0};

  {
    auto writer = dir.Session();
    // Segment 0: doc1 + doc3 -- both have string + int columns.
    {
      auto& seg = writer;
      for (const size_t i : {0u, 2u}) {
        auto doc = seg.Insert();
        tests::StringField s{"doc_string", std::string{kStrings[i]}};
        s.id = kStringId;
        tests::InsertField(doc, s);
        irs::tests::StoreFieldAt(*doc.Columns(), kStringId, doc.DocId(), s);
        tests::IntField n{"doc_int", kInts[i]};
        n.id = kIntId;
        tests::InsertField(doc, n);
        irs::tests::StoreFieldAt(*doc.Columns(), kIntId, doc.DocId(), n);
      }
    }
    dir.Commit(writer);
    // Segment 1: doc2 (string + int) and doc4 (string + another_column).
    {
      auto& seg = writer;
      {
        auto doc = seg.Insert();
        tests::StringField s{"doc_string", std::string{kStrings[1]}};
        s.id = kStringId;
        tests::InsertField(doc, s);
        irs::tests::StoreFieldAt(*doc.Columns(), kStringId, doc.DocId(), s);
        tests::IntField n{"doc_int", kInts[1]};
        n.id = kIntId;
        tests::InsertField(doc, n);
        irs::tests::StoreFieldAt(*doc.Columns(), kIntId, doc.DocId(), n);
      }
      {
        auto doc = seg.Insert();
        tests::StringField s{"doc_string", std::string{kStrings[3]}};
        s.id = kStringId;
        tests::InsertField(doc, s);
        irs::tests::StoreFieldAt(*doc.Columns(), kStringId, doc.DocId(), s);
        tests::StringField a{"another_column", "another_value"};
        a.id = kAnotherId;
        tests::InsertField(doc, a);
        irs::tests::StoreFieldAt(*doc.Columns(), kAnotherId, doc.DocId(), a);
      }
    }
    dir.Commit(writer);
    tests::Remove(dir, MakeByTerm("doc_string", "string4_data"));
    dir.Commit(writer);
  }

  // Pre-merge inspection. Track which segment doc3 ended up in -- the
  // batching order above puts {doc1, doc3} into segment 0, and
  // {doc2, doc4} into segment 1, but pin those expectations by reading
  // doc_string from each segment.
  {
    auto reader = dir.Read();
    ASSERT_EQ(2, reader.size());
    ASSERT_EQ(2, reader[0].Docs());
    ASSERT_EQ(2, reader[0].LiveDocs());
    ASSERT_EQ(2, reader[1].Docs());
    ASSERT_EQ(1, reader[1].LiveDocs());  // doc4 removed

    // Segment 0: string + int present, another_column absent.
    {
      auto& segment = reader[0];
      const auto* str_col = segment.Column(kStringId);
      const auto* int_col = segment.Column(kIntId);
      ASSERT_NE(nullptr, str_col);
      ASSERT_NE(nullptr, int_col);
      EXPECT_EQ(nullptr, segment.Column(kAnotherId));
      EXPECT_EQ(nullptr, segment.Column(kUnusedId));

      // Expected per local doc id: doc1 -> string1, doc2(local) -> doc3.
      const std::unordered_map<std::string, int32_t> expected{
        {std::string{kStrings[0]}, kInts[0]},
        {std::string{kStrings[2]}, kInts[2]},
      };

      irs::tests::BlobPointReader sr{segment, *str_col};
      irs::tests::BlobPointReader ir{segment, *int_col};
      std::unordered_map<std::string, int32_t> seen;
      for (size_t i = 0; i < 2; ++i) {
        const irs::doc_id_t doc = i;
        const auto sb = sr.Get(doc);
        const auto* p = sb.data();
        const auto len = irs::vread<uint32_t>(p);
        std::string s(reinterpret_cast<const char*>(p), len);

        const auto ib = ir.Get(doc);
        ASSERT_FALSE(ib.empty());
        duckdb::MemoryReader in{ib};
        const auto v = irs::ReadZV32(in);

        EXPECT_EQ(expected.count(s), 1u);
        EXPECT_EQ(expected.at(s), v);
        seen.emplace(std::move(s), v);
      }
      EXPECT_EQ(expected, seen);
    }

    // Segment 1: string + int present (live doc2), another_column also
    // present (but its only contributor, doc4, was removed). Probing
    // doc4 via the live-docs mask must skip it.
    {
      auto& segment = reader[1];
      const auto* str_col = segment.Column(kStringId);
      const auto* int_col = segment.Column(kIntId);
      const auto* another_col = segment.Column(kAnotherId);
      ASSERT_NE(nullptr, str_col);
      ASSERT_NE(nullptr, int_col);
      ASSERT_NE(nullptr, another_col);
      EXPECT_EQ(nullptr, segment.Column(kUnusedId));

      // doc4's columns are still on disk; the live-docs mask hides it.
      // Use docs_iterator() to confirm only one local doc id is live.
      std::vector<irs::doc_id_t> live;
      auto it = segment.DocsIterator();
      for (auto doc = it->Next(); !irs::doc_limits::eof(doc);
           doc = it->Next()) {
        live.push_back(doc);
      }
      ASSERT_EQ(1u, live.size());
      const auto live_doc = live.front();

      irs::tests::BlobPointReader sr{segment, *str_col};
      irs::tests::BlobPointReader ir{segment, *int_col};
      const auto sb = sr.Get(live_doc);
      const auto* p = sb.data();
      const auto len = irs::vread<uint32_t>(p);
      const std::string_view got{reinterpret_cast<const char*>(p), len};
      EXPECT_EQ(kStrings[1], got);
      const auto ib = ir.Get(live_doc);
      ASSERT_FALSE(ib.empty());
      duckdb::MemoryReader in{ib};
      EXPECT_EQ(kInts[1], irs::ReadZV32(in));
    }
  }

  // Compact to a single segment.
  {
    auto writer = dir.Session();
    dir.Merge(
      irs::index_utils::MakePolicy(irs::index_utils::CompactionCount{}));
    dir.Commit(writer);
  }

  auto merged_reader = dir.Read();
  ASSERT_EQ(1, merged_reader.size());
  auto& merged = merged_reader[0];
  ASSERT_EQ(3, merged.Docs());
  ASSERT_EQ(3, merged.LiveDocs());

  // doc_string + doc_int survive across all 3 live docs with their
  // original payloads intact. Walk the merged segment doc-by-doc and
  // cross-check (string, int) pairs by exact value -- order is
  // implementation-defined, so we collect into an unordered_map and
  // compare to the live-docs-only expectation.
  const std::unordered_map<std::string, int32_t> expected_live{
    {std::string{kStrings[0]}, kInts[0]},
    {std::string{kStrings[1]}, kInts[1]},
    {std::string{kStrings[2]}, kInts[2]},
  };

  const auto* str_col = merged.Column(kStringId);
  const auto* int_col = merged.Column(kIntId);
  ASSERT_NE(nullptr, str_col);
  ASSERT_NE(nullptr, int_col);

  {
    irs::tests::BlobPointReader sr{merged, *str_col};
    irs::tests::BlobPointReader ir{merged, *int_col};
    std::unordered_map<std::string, int32_t> seen;
    for (size_t i = 0; i < 3; ++i) {
      const irs::doc_id_t doc = i;
      SCOPED_TRACE(testing::Message("merged doc ") << doc);

      ASSERT_FALSE(sr.IsNull(doc));
      ASSERT_FALSE(ir.IsNull(doc));
      const auto sb = sr.Get(doc);
      const auto* p = sb.data();
      const auto len = irs::vread<uint32_t>(p);
      std::string s(reinterpret_cast<const char*>(p), len);

      const auto ib = ir.Get(doc);
      duckdb::MemoryReader in{ib};
      const auto v = irs::ReadZV32(in);

      seen.emplace(std::move(s), v);
    }
    EXPECT_EQ(expected_live, seen);
    EXPECT_FALSE(seen.contains(std::string{kStrings[3]}));
  }

  // Also verify the same expectation via VisitBlobColumn (streaming
  // walk). The visitor must see exactly three rows.
  {
    std::unordered_map<std::string, irs::doc_id_t> visited_strings;
    const bool ok = irs::tests::VisitBlobColumn(
      merged.Base().Reader(), *str_col,
      [&](irs::doc_id_t doc, irs::bytes_view payload) {
        const auto* p = payload.data();
        const auto len = irs::vread<uint32_t>(p);
        std::string v(reinterpret_cast<const char*>(p), len);
        return visited_strings.emplace(std::move(v), doc).second;
      });
    EXPECT_TRUE(ok);
    EXPECT_EQ(3u, visited_strings.size());
    EXPECT_TRUE(visited_strings.contains(std::string{kStrings[0]}));
    EXPECT_TRUE(visited_strings.contains(std::string{kStrings[1]}));
    EXPECT_TRUE(visited_strings.contains(std::string{kStrings[2]}));
    EXPECT_FALSE(visited_strings.contains(std::string{kStrings[3]}));

    std::unordered_map<int32_t, irs::doc_id_t> visited_ints;
    const bool ok_int = irs::tests::VisitBlobColumn(
      merged.Base().Reader(), *int_col,
      [&](irs::doc_id_t doc, irs::bytes_view payload) {
        duckdb::MemoryReader in{payload};
        return visited_ints.emplace(irs::ReadZV32(in), doc).second;
      });
    EXPECT_TRUE(ok_int);
    EXPECT_EQ(3u, visited_ints.size());
    EXPECT_TRUE(visited_ints.contains(kInts[0]));
    EXPECT_TRUE(visited_ints.contains(kInts[1]));
    EXPECT_TRUE(visited_ints.contains(kInts[2]));
  }

  // `another_column` may survive as a column slot inherited from segment 1
  // (the cs merge does not GC columns whose only source doc was
  // removed) -- but every surviving doc must read null for it, and a
  // VisitBlobColumn walk must never invoke the visitor.
  if (const auto* another = merged.Column(kAnotherId); another != nullptr) {
    irs::tests::BlobPointReader vals{merged, *another};
    for (size_t i = 0; i < 3; ++i) {
      const irs::doc_id_t doc = i;
      EXPECT_TRUE(vals.IsNull(doc)) << "doc=" << doc;
    }
    size_t calls = 0;
    const bool ok = irs::tests::VisitBlobColumn(
      merged.Base().Reader(), *another, [&](irs::doc_id_t, irs::bytes_view) {
        ++calls;
        return true;
      });
    EXPECT_TRUE(ok);
    EXPECT_EQ(0u, calls);
  }

  // No accidental extra column at unrelated ids.
  EXPECT_EQ(nullptr, merged.Column(kUnusedId));
  EXPECT_EQ(nullptr, merged.Column(/*far-out=*/2048));

  // Repeated Column(id) returns the same instance for the surviving
  // columns -- cross-segment id-stability invariant the merge preserves.
  EXPECT_EQ(str_col, merged.Column(kStringId));
  EXPECT_EQ(int_col, merged.Column(kIntId));

  // Sub-scenario: remove a doc whose deletion does NOT drop any
  // column entirely. Use a fresh directory + 4 docs where every doc
  // carries all 3 columns; remove doc2; expect 3 live docs post-merge
  // and all three column slots still present + iterable.
  {
    tests::IndexDir dir2{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    {
      auto writer = dir2.Session();
      // Segment 0: doc1, doc2 -- both carry all 3 columns.
      {
        auto& seg = writer;
        for (size_t i = 0; i < 2; ++i) {
          auto d = seg.Insert();
          tests::StringField s{"doc_string", std::string{kStrings[i]}};
          s.id = kStringId;
          tests::InsertField(d, s);
          irs::tests::StoreFieldAt(*d.Columns(), kStringId, d.DocId(), s);
          tests::IntField n{"doc_int", kInts[i]};
          n.id = kIntId;
          tests::InsertField(d, n);
          irs::tests::StoreFieldAt(*d.Columns(), kIntId, d.DocId(), n);
          tests::StringField a{"another_column",
                               "shared_value_" + std::to_string(i)};
          a.id = kAnotherId;
          tests::InsertField(d, a);
          irs::tests::StoreFieldAt(*d.Columns(), kAnotherId, d.DocId(), a);
        }
      }
      dir2.Commit(writer);
      // Segment 1: doc3, doc4 -- same shape.
      {
        auto& seg = writer;
        for (size_t i = 2; i < 4; ++i) {
          auto d = seg.Insert();
          tests::StringField s{"doc_string", std::string{kStrings[i]}};
          s.id = kStringId;
          tests::InsertField(d, s);
          irs::tests::StoreFieldAt(*d.Columns(), kStringId, d.DocId(), s);
          tests::IntField n{"doc_int", i == 3 ? 4 * 42 : kInts[i]};
          n.id = kIntId;
          tests::InsertField(d, n);
          irs::tests::StoreFieldAt(*d.Columns(), kIntId, d.DocId(), n);
          tests::StringField a{"another_column",
                               "shared_value_" + std::to_string(i)};
          a.id = kAnotherId;
          tests::InsertField(d, a);
          irs::tests::StoreFieldAt(*d.Columns(), kAnotherId, d.DocId(), a);
        }
      }
      dir2.Commit(writer);
      // Remove doc2 -- still leaves the other two columns (doc_int,
      // another_column) populated in every remaining live doc.
      tests::Remove(dir2, MakeByTerm("doc_string", "string2_data"));
      dir2.Commit(writer);
    }

    // Compact.
    {
      auto writer = dir2.Session();
      ASSERT_TRUE(dir2.Merge(
        irs::index_utils::MakePolicy(irs::index_utils::CompactionCount{})));
      dir2.Commit(writer);
    }

    auto reader2 = dir2.Read();
    ASSERT_EQ(1, reader2.size());
    auto& merged2 = reader2[0];
    ASSERT_EQ(3, merged2.LiveDocs());

    const auto* sc = merged2.Column(kStringId);
    const auto* ic = merged2.Column(kIntId);
    const auto* ac = merged2.Column(kAnotherId);
    ASSERT_NE(nullptr, sc);
    ASSERT_NE(nullptr, ic);
    ASSERT_NE(nullptr, ac);

    // doc2 dropped -- but doc1, doc3, doc4 must all be readable on
    // every column. Track per-string the (int, another) so we can
    // confirm both surviving columns still align row-for-row.
    irs::tests::BlobPointReader sr{merged2, *sc};
    irs::tests::BlobPointReader ir{merged2, *ic};
    irs::tests::BlobPointReader ar{merged2, *ac};
    std::set<std::string> strings;
    std::set<int32_t> ints;
    std::set<std::string> anothers;
    for (irs::doc_id_t doc = 0, end = merged2.Docs(); doc < end; ++doc) {
      if (sr.IsNull(doc)) {
        // The killed doc is still on disk; the live-docs filter is the
        // segment-level mask. Skip it for this aggregation.
        EXPECT_TRUE(ir.IsNull(doc));
        EXPECT_TRUE(ar.IsNull(doc));
        continue;
      }
      const auto sb = sr.Get(doc);
      const auto* p = sb.data();
      const auto len = irs::vread<uint32_t>(p);
      strings.emplace(reinterpret_cast<const char*>(p), len);

      const auto ib = ir.Get(doc);
      duckdb::MemoryReader iin{ib};
      ints.emplace(irs::ReadZV32(iin));

      const auto ab = ar.Get(doc);
      const auto* ap = ab.data();
      const auto alen = irs::vread<uint32_t>(ap);
      anothers.emplace(reinterpret_cast<const char*>(ap), alen);
    }
    EXPECT_EQ(3u, strings.size());
    EXPECT_TRUE(strings.contains("string1_data"));
    EXPECT_FALSE(strings.contains("string2_data"));
    EXPECT_TRUE(strings.contains("string3_data"));
    EXPECT_TRUE(strings.contains("string4_data"));
    EXPECT_EQ(3u, ints.size());
    EXPECT_TRUE(ints.contains(1 * 42));
    EXPECT_FALSE(ints.contains(2 * 42));
    EXPECT_TRUE(ints.contains(3 * 42));
    EXPECT_TRUE(ints.contains(4 * 42));
    EXPECT_EQ(3u, anothers.size());
    EXPECT_TRUE(anothers.contains("shared_value_0"));
    EXPECT_FALSE(anothers.contains("shared_value_1"));
    EXPECT_TRUE(anothers.contains("shared_value_2"));
    EXPECT_TRUE(anothers.contains("shared_value_3"));
  }
}

TEST_P(MergeWriterTestCase, MergeKeepsTheColumnCompressionLevel) {
  constexpr irs::field_id kLevelId = kDocStringId;
  constexpr size_t kDocsPerSegment = 100;
  const auto dir = MemoryDir();
  for (size_t s = 0; s < 2; ++s) {
    auto batch = dir.Session();
    for (size_t i = 0; i < kDocsPerSegment; ++i) {
      auto doc = batch.Insert();
      tests::StringField foo{"foo", "bar"};
      foo.id = kFooId;
      tests::InsertField(doc, foo);
      auto& cw = doc.Columns()->OpenColumn(
        kLevelId, duckdb::LogicalType::VARCHAR,
        {.compression = duckdb::CompressionType::COMPRESSION_DICT_ZSTD,
         .codec_params = irs::ColCodecParams{.compression_level = 1}});
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, 1};
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
        duckdb::StringVector::AddString(
          v, "value-" + std::to_string(s * kDocsPerSegment + i));
      cw.Append(static_cast<uint32_t>(doc.DocId()), v, 1);
    }
    dir.Commit(batch);
  }
  const auto reader = dir.Read();
  ASSERT_EQ(2, reader.size());

  for (const uint8_t column_level : {uint8_t{0}, uint8_t{9}}) {
    SCOPED_TRACE(testing::Message("column level ")
                 << static_cast<int>(column_level));
    irs::FunctionFieldOptions field_options{
      [column_level](irs::field_id id) {
        if (id != kLevelId) {
          return irs::ColumnOptions{};
        }
        return irs::ColumnOptions{
          .compression = duckdb::CompressionType::COMPRESSION_DICT_ZSTD,
          .compression_level = column_level};
      },
      irs::tests::MakeNormColumnIdProvider(),
      DEFAULT_ROW_GROUP_SIZE,
      {}};
    field_options.codec_params = irs::ColCodecParams{.compression_level = 2};
    const auto merged_dir = MemoryDir();
    const auto merged =
      MergeAll(merged_dir, reader, {.field_options = &field_options});
    ASSERT_NE(nullptr, merged.segment);
    ASSERT_EQ(2 * kDocsPerSegment, merged.segment->Docs());
    const auto& cs = merged.segment->Reader();
    const auto* col = cs.Column(kLevelId);
    ASSERT_NE(nullptr, col);
    ASSERT_FALSE(col->DataBlocks().empty());
    irs::ReadContext ctx{cs};
    irs::BlockWindow window{};
    uint64_t row = 0;
    for (const auto& block : col->DataBlocks()) {
      EXPECT_EQ(block.codec->type,
                duckdb::CompressionType::COMPRESSION_DICT_ZSTD);
      window = col->Locate(row, window);
      auto seg = col->OpenSegment(window.block, ctx);
      auto info = seg->function.get_segment_info(*seg);
      EXPECT_EQ(info["level"], column_level == 0 ? "2" : "9");
      row += block.tuple_count;
    }
  }
}

TEST_P(MergeWriterTestCase, MergeTrainsTextDictionaryFromTheWholeColumn) {
  constexpr irs::field_id kTextId = kDocStringId;
  constexpr size_t kDocsPerSegment = 30000;
  const auto value = [](size_t g) {
    static constexpr std::string_view kVerbs[] = {
      "handled request", "rejected payment", "retried connection",
      "flushed cache",   "opened session",   "closed stream",
      "queued job",      "scheduled task"};
    static constexpr std::string_view kServices[] = {
      "checkout", "frontend", "cart", "shipping", "currency", "ads", "email"};
    static constexpr std::string_view kAlphabet =
      "abcdefghijklmnopqrstuvwxyz0123456789";
    std::mt19937_64 rng{g * 0x9E3779B97F4A7C15ULL + 7};
    std::string id;
    for (int i = 0; i < 16; ++i) {
      id.push_back(kAlphabet[rng() % kAlphabet.size()]);
    }
    return "2026-10-05T12:" + std::to_string(rng() % 60) + " INFO " +
           std::string{kServices[rng() % std::size(kServices)]} + " " +
           std::string{kVerbs[rng() % std::size(kVerbs)]} + " id=" + id +
           " user=" + std::to_string(rng() % 100000) + " took " +
           std::to_string(rng() % 997) + "ms";
  };
  const auto dir = MemoryDir();
  for (size_t s = 0; s < 2; ++s) {
    auto batch = dir.Session();
    for (size_t i = 0; i < kDocsPerSegment; ++i) {
      auto doc = batch.Insert();
      tests::StringField foo{"foo", "bar"};
      foo.id = kFooId;
      tests::InsertField(doc, foo);
      auto& cw = doc.Columns()->OpenColumn(
        kTextId, duckdb::LogicalType::VARCHAR,
        {.codec_params = irs::ColCodecParams{.tier = irs::WriteTier::Flush}});
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, 1};
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
        duckdb::StringVector::AddString(v, value(s * kDocsPerSegment + i));
      cw.Append(static_cast<uint32_t>(doc.DocId()), v, 1);
    }
    dir.Commit(batch);
  }
  const auto reader = dir.Read();
  ASSERT_EQ(2, reader.size());

  irs::FunctionFieldOptions field_options{
    [](irs::field_id) {
      return irs::ColumnOptions{.compression =
                                  duckdb::CompressionType::COMPRESSION_LZ4};
    },
    irs::tests::MakeNormColumnIdProvider(),
    DEFAULT_ROW_GROUP_SIZE,
    {}};
  const auto merged_dir = MemoryDir();
  const auto merged =
    MergeAll(merged_dir, reader, {.field_options = &field_options});
  ASSERT_NE(nullptr, merged.segment);
  ASSERT_EQ(2 * kDocsPerSegment, merged.segment->Docs());
  const auto& cs = merged.segment->Reader();
  const auto* col = cs.Column(kTextId);
  ASSERT_NE(nullptr, col);
  ASSERT_FALSE(col->DataBlocks().empty());
  irs::ReadContext ctx{cs};
  bool trained = false;
  for (size_t b = 0; b < col->DataBlocks().size() && !trained; ++b) {
    auto seg = col->OpenSegment(b, ctx);
    auto info = seg->function.get_segment_info(*seg);
    trained = info["dictionary"] == "local";
  }
  EXPECT_TRUE(trained);

  auto state = col->InitScan(ctx);
  uint64_t row = 0;
  while (row < col->RowCount()) {
    const auto take =
      std::min<uint64_t>(col->RowCount() - row, STANDARD_VECTOR_SIZE);
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    col->Scan(state, out, take);
    out.Flatten();
    const auto* data = duckdb::FlatVector::GetData<duckdb::string_t>(out);
    for (uint64_t k = 0; k < take; ++k) {
      ASSERT_EQ(data[k].GetString(), value(row + k)) << "row " << row + k;
    }
    row += take;
  }
}

TEST_P(MergeWriterTestCase, test_merge_writer_sorted) {
  const std::vector<std::vector<std::optional<std::string>>> segments{
    {std::nullopt, "kiwi", "fig", "apple"},
    {"quince", "pear", "lime", "date"},
    {std::nullopt, "plum", "banana"},
  };
  const auto dir = MemoryDir();
  for (size_t s = 0; s != segments.size(); ++s) {
    auto batch = dir.Session();
    for (const auto& key : segments[s]) {
      auto doc = batch.Insert();
      tests::StringField name{"foo", key.value_or(absl::StrCat("none", s))};
      name.id = kFooId;
      ASSERT_TRUE(tests::InsertField(doc, name));
      tests::StringField same{"same", "AAA"};
      same.id = kSameId;
      ASSERT_TRUE(tests::InsertField(doc, same));
      if (!key) {
        continue;
      }
      auto& cw =
        doc.Columns()->OpenColumn(kDocStringId, duckdb::LogicalType::VARCHAR);
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, 1};
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
        duckdb::StringVector::AddString(v, *key);
      duckdb::FlatVector::SetSize(v, 1);
      cw.Append(static_cast<uint32_t>(doc.DocId()), v, 1);
    }
    dir.Commit(batch);
  }
  tests::Remove(dir, MakeByTerm("foo", "quince"));
  const auto reader = dir.Read();
  ASSERT_EQ(segments.size(), reader.size());
  EXPECT_EQ(4, reader[0].Docs());
  EXPECT_EQ(4, reader[0].LiveDocs());
  EXPECT_EQ(4, reader[1].Docs());
  EXPECT_EQ(3, reader[1].LiveDocs());
  EXPECT_EQ(3, reader[2].Docs());
  EXPECT_EQ(3, reader[2].LiveDocs());

  irs::FunctionFieldOptions field_options{
    [](irs::field_id) { return irs::ColumnOptions{}; },
    irs::tests::MakeNormColumnIdProvider(),
    DEFAULT_ROW_GROUP_SIZE,
    {}};
  const std::vector<irs::SortKey> sort{
    {{.column = kDocStringId,
      .order = duckdb::OrderType::DESCENDING,
      .null_order = duckdb::OrderByNullType::NULLS_FIRST}}};
  const auto merged_dir = MemoryDir();
  const auto merged = MergeAll(
    merged_dir, reader, {.field_options = &field_options, .sort = &sort});
  ASSERT_NE(nullptr, merged.segment);
  const auto segment = merged.View();
  const std::vector<std::string> expected{"none0",  "none2", "plum", "pear",
                                          "lime",   "kiwi",  "fig",  "date",
                                          "banana", "apple"};
  ASSERT_EQ(expected.size(), segment.Docs());
  EXPECT_EQ(expected.size(), segment.LiveDocs());
  std::vector<irs::doc_id_t> all(expected.size());
  absl::c_iota(all, irs::doc_limits::kMin);

  const auto* col = segment.Column(kDocStringId);
  ASSERT_NE(nullptr, col);
  EXPECT_EQ(expected.size(), col->RowCount());
  irs::ReadContext ctx{segment.Base().Reader()};
  auto state = col->InitScan(ctx);
  duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  col->Scan(state, out, col->RowCount());
  for (size_t row = 0; row != expected.size(); ++row) {
    const auto value = out.GetValue(row);
    EXPECT_EQ(
      expected[row].starts_with("none") ? std::string{"NULL"} : expected[row],
      value.IsNull() ? std::string{"NULL"} : value.ToString())
      << row;
  }

  const auto* terms = segment.Field(kFooId);
  ASSERT_NE(nullptr, terms);
  for (size_t row = 0; row != expected.size(); ++row) {
    auto it = terms->iterator();
    ASSERT_TRUE(
      it->seek(irs::ViewCast<irs::byte_type>(std::string_view{expected[row]})));
    const auto postings = tests::PostingsOf(*terms, it->cookie());
    irs::doc_id_t docs[irs::doc_limits::kBlockSize];
    uint32_t freqs[irs::doc_limits::kBlockSize];
    ASSERT_EQ(1, postings->NextDocs(docs, freqs)) << expected[row];
    EXPECT_EQ(static_cast<irs::doc_id_t>(row), docs[0]) << expected[row];
  }
  EXPECT_EQ(expected.size(), terms->size());
  EXPECT_EQ(expected.size(), terms->docs_count());
  EXPECT_EQ(irs::ViewCast<irs::byte_type>(std::string_view{"apple"}),
            (terms->min)());
  EXPECT_EQ(irs::ViewCast<irs::byte_type>(std::string_view{"plum"}),
            (terms->max)());
  EXPECT_FALSE(terms->iterator()->seek(
    irs::ViewCast<irs::byte_type>(std::string_view{"quince"})));

  const auto* same = segment.Field(kSameId);
  ASSERT_NE(nullptr, same);
  EXPECT_EQ(1, same->size());
  auto same_it = same->iterator();
  ASSERT_TRUE(
    same_it->seek(irs::ViewCast<irs::byte_type>(std::string_view{"AAA"})));
  std::vector<irs::doc_id_t> same_docs;
  auto same_postings = tests::MaskPostings(segment, *same, same_it->cookie());
  for (auto doc = same_postings->Next(); !irs::doc_limits::eof(doc);
       doc = same_postings->Next()) {
    same_docs.push_back(doc);
  }
  EXPECT_EQ(all, same_docs);

  const std::vector<const irs::SegmentView*> inputs{&reader[0], &reader[1],
                                                    &reader[2]};
  EXPECT_EQ("", tests::merge::FirstDifference(
                  tests::merge::ExpectedSortedMerge(inputs, sort),
                  tests::merge::Dump(segment)));
}

TEST_P(MergeWriterTestCase, sorted_compaction_keeps_each_segment_contiguous) {
  constexpr size_t kSegments = 3;
  constexpr size_t kDocs = 10;
  const auto dir = MemoryDir();
  tests::IndexOptions options;
  options.sort = std::make_shared<const std::vector<irs::SortKey>>(
    std::vector<irs::SortKey>{{.column = kDocStringId}});
  {
    std::array<irs::SegmentSession, kSegments> batches{
      dir.Session(options), dir.Session(options), dir.Session(options)};
    for (size_t s = 0; s != kSegments; ++s) {
      for (size_t i = 0; i != kDocs; ++i) {
        auto doc = batches[s].Insert();
        tests::StringField foo{"foo", "bar"};
        foo.id = kFooId;
        ASSERT_TRUE(tests::InsertField(doc, foo));
        tests::merge::WriteValue(doc, kDocStringId,
                                 duckdb::LogicalType::VARCHAR,
                                 duckdb::Value{"bar"});
        tests::merge::WriteValue(
          doc, kSeqId, duckdb::LogicalType::BIGINT,
          duckdb::Value::BIGINT(static_cast<int64_t>(s * kDocs + i)));
      }
    }
    for (auto& batch : batches) {
      dir.Commit(batch);
    }
  }
  {
    const auto reader = dir.Read();
    ASSERT_EQ(kSegments, reader.size());
    for (const auto& segment : reader) {
      EXPECT_EQ(kDocs, segment.Docs());
      EXPECT_EQ(kDocs, segment.LiveDocs());
    }
  }

  ASSERT_NE(
    0, dir.Merge(irs::index_utils::MakePolicy(irs::index_utils::CompactionCount{
                   std::numeric_limits<size_t>::max()}),
                 options));
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& segment = reader[0];
  ASSERT_EQ(kSegments * kDocs, segment.Docs());
  ASSERT_EQ(kSegments * kDocs, segment.LiveDocs());
  const auto seq = tests::merge::LiveValues(segment, kSeqId);
  ASSERT_EQ(kSegments * kDocs, seq.size());
  std::vector<int64_t> firsts;
  for (size_t block = 0; block != kSegments; ++block) {
    std::vector<int64_t> values;
    for (size_t i = 0; i != kDocs; ++i) {
      values.emplace_back(seq[block * kDocs + i].GetValue<int64_t>());
    }
    absl::c_sort(values);
    std::vector<int64_t> expected(kDocs);
    absl::c_iota(expected, values.front());
    EXPECT_EQ(0, values.front() % static_cast<int64_t>(kDocs))
      << "block " << block;
    EXPECT_EQ(expected, values) << "block " << block;
    firsts.emplace_back(values.front());
  }
  absl::c_sort(firsts);
  EXPECT_EQ((std::vector<int64_t>{0, 10, 20}), firsts);
}

TEST_P(MergeWriterTestCase, merges_every_dictionary_of_a_layout) {
  constexpr irs::field_id kField = 1;
  constexpr irs::field_id kOther = 2;
  constexpr irs::field_id kList = 3;
  constexpr uint32_t kDocs = 4;
  const auto keyword = [](size_t segment, uint32_t i) {
    return absl::StrCat("s", segment, "-", i);
  };

  for (const bool paths : {false, true}) {
    SCOPED_TRACE(paths);
    tests::IndexDir data_dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    {
      auto writer = data_dir.Session();
      for (size_t segment = 0; segment != 2; ++segment) {
        auto& trx = writer;
        {
          auto doc = trx.Insert(kDocs);
          ASSERT_TRUE(doc);
          const auto d = doc.DocId();
          const auto field = tests::FieldOrPath(doc, paths, kField, "field");
          const auto list = tests::FieldOrPath(doc, paths, kList, "list");
          ASSERT_TRUE(doc.WithMemberDocs(
            field, irs::DictLayout::Json, [&](irs::MemberDocs& docs) {
              docs.Push(irs::DictMember::Nulls, d);
              if (segment == 0) {
                docs.Push(irs::DictMember::JsonNulls, d + 1);
              } else {
                docs.Push(irs::DictMember::False, d + 2);
              }
              docs.Push(irs::DictMember::True, d + 3);
              docs.PushAll(irs::DictMember::Present, kDocs - 1, d + 1);
            }));
          ASSERT_TRUE(doc.WithMemberDocs(
            list, irs::DictLayout::StringList, [&](irs::MemberDocs& docs) {
              docs.Push(irs::DictMember::NullElements, d);
            }));
          ASSERT_TRUE(doc.WithField(
            field, irs::JsonLayout::kNumbers, irs::IndexFeatures::Ranges,
            [&](irs::FieldInverter& fld) {
              return fld.InvertNumerics<int64_t>([&](auto&& emit) {
                for (uint32_t i = 1; i != kDocs; ++i) {
                  emit(static_cast<int64_t>(segment * 10 + i), d + i);
                }
              });
            }));
          std::vector<std::string> values;
          for (uint32_t i = 0; i != kDocs; ++i) {
            values.push_back(keyword(segment, i));
          }
          for (const auto id : {field, kOther}) {
            ASSERT_TRUE(doc.WithField(
              id,
              id == field ? irs::JsonLayout::kStrings
                          : irs::StringLayout::kStrings,
              irs::IndexFeatures::None, [&](irs::FieldInverter& fld) {
                return fld.InvertKeywords([&](auto&& emit) {
                  for (uint32_t i = 0; i != kDocs; ++i) {
                    emit(
                      duckdb::string_t{values[i].data(),
                                       static_cast<uint32_t>(values[i].size())},
                      d + i);
                  }
                });
              }));
          }
        }
        data_dir.Commit(writer);
      }
      tests::Remove(data_dir,
                    tests::Terms{.field = kOther, .values = {keyword(1, 1)}});
      data_dir.Commit(writer);
    }

    auto reader = data_dir.Read();
    ASSERT_EQ(2, reader.size());

    tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    const irs::SegmentWriterOptions options{};
    irs::MergeWriter writer(dir.Directory(), options);
    writer.Reset(reader);
    const auto merged_segment = FlushInto(writer, dir);
    ASSERT_NE(nullptr, merged_segment.segment);
    const auto segment_view = merged_segment.View();
    const auto* segment = &segment_view;
    ASSERT_EQ(2 * kDocs - 1, segment->Docs());
    const auto field =
      tests::FieldOrPath(segment->Base(), paths, kField, "field");
    const auto list = tests::FieldOrPath(segment->Base(), paths, kList, "list");
    ASSERT_EQ(paths, irs::field_limits::IsPath(field));
    ASSERT_EQ(paths, irs::field_limits::IsPath(list));

    const auto docs_of = [&](irs::field_id id, irs::DictRef dict) {
      std::vector<irs::doc_id_t> docs;
      const auto* terms = segment->Field(id, dict);
      EXPECT_NE(nullptr, terms);
      if (!terms) {
        return docs;
      }
      auto it = terms->iterator();
      while (it->next()) {
        auto postings =
          ::tests::Docs(*terms, it->cookie(), irs::IndexFeatures::None);
        for (auto doc = postings->Next(); !irs::doc_limits::eof(doc);
             doc = postings->Next()) {
          docs.push_back(doc);
        }
      }
      absl::c_sort(docs);
      return docs;
    };
    using Docs = std::vector<irs::doc_id_t>;
    const auto layout_of = [&](irs::field_id id) {
      return segment->Fields(id).front()->meta().dict.layout;
    };
    EXPECT_EQ(irs::DictLayout::Json, layout_of(field));
    EXPECT_EQ(irs::DictLayout::String, layout_of(kOther));
    EXPECT_EQ(irs::DictLayout::StringList, layout_of(list));
    EXPECT_EQ((Docs{0, 4}), docs_of(field, irs::JsonLayout::kNulls));
    EXPECT_EQ((Docs{1}), docs_of(field, irs::JsonLayout::kJsonNulls));
    EXPECT_EQ((Docs{5}), docs_of(field, irs::JsonLayout::kFalse));
    EXPECT_EQ((Docs{3, 6}), docs_of(field, irs::JsonLayout::kTrue));
    EXPECT_EQ((Docs{1, 2, 3, 5, 6}), docs_of(field, irs::JsonLayout::kPresent));
    EXPECT_EQ((Docs{1, 2, 3, 5, 6}), docs_of(field, irs::JsonLayout::kNumbers));
    EXPECT_EQ((Docs{0, 1, 2, 3, 4, 5, 6}),
              docs_of(field, irs::JsonLayout::kStrings));
    EXPECT_EQ((Docs{0, 1, 2, 3, 4, 5, 6}),
              docs_of(kOther, irs::StringLayout::kStrings));
    EXPECT_EQ((Docs{0, 4}),
              docs_of(list, irs::StringListLayout::kNullElements));
    EXPECT_EQ(nullptr, segment->Field(kOther, irs::StringLayout::kNulls));
    EXPECT_EQ(nullptr, segment->Field(list, irs::StringListLayout::kNulls));
    EXPECT_EQ(nullptr, segment->Field(list, irs::StringListLayout::kStrings));
    EXPECT_EQ(
      irs::IndexFeatures::Ranges,
      segment->Field(field, irs::JsonLayout::kNumbers)->meta().index_features);
  }
}

TEST_P(MergeWriterTestCase, merges_every_member_of_a_json_list) {
  constexpr irs::field_id kField = 1;
  constexpr uint32_t kDocs = 3;

  for (const bool paths : {false, true}) {
    SCOPED_TRACE(paths);
    tests::IndexDir data_dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    {
      auto writer = data_dir.Session();
      for (size_t segment = 0; segment != 2; ++segment) {
        auto& trx = writer;
        {
          auto doc = trx.Insert(kDocs);
          ASSERT_TRUE(doc);
          const auto d = doc.DocId();
          const auto field = tests::FieldOrPath(doc, paths, kField, "tags");
          ASSERT_TRUE(doc.WithMemberDocs(
            field, irs::DictLayout::JsonList, [&](irs::MemberDocs& docs) {
              if (segment == 0) {
                docs.Push(irs::DictMember::Nulls, d);
                docs.Push(irs::DictMember::False, d + 1);
                docs.Push(irs::DictMember::JsonNulls, d + 2);
              } else {
                docs.Push(irs::DictMember::NullElements, d);
                docs.Push(irs::DictMember::True, d + 1);
                docs.Push(irs::DictMember::JsonNulls, d + 1);
                docs.Push(irs::DictMember::TextFalse, d);
                docs.Push(irs::DictMember::TextFalse, d + 2);
              }
              docs.Push(irs::DictMember::TextTrue, d + segment);
            }));
          for (const auto member :
               {irs::DictMember::Numbers, irs::DictMember::TextNumbers}) {
            const auto row = d + (member == irs::DictMember::Numbers ? 1 : 2);
            ASSERT_TRUE(doc.WithField(
              field, irs::JsonListLayout::Of(member),
              irs::IndexFeatures::Ranges, [&](irs::FieldInverter& fld) {
                return fld.InvertNumerics<int64_t>([&](auto&& emit) {
                  emit(static_cast<int64_t>(segment), row);
                });
              }));
          }
          const auto value = absl::StrCat("s", segment);
          ASSERT_TRUE(doc.WithField(
            field, irs::JsonListLayout::kStrings, irs::IndexFeatures::None,
            [&](irs::FieldInverter& fld) {
              return fld.InvertKeywords([&](auto&& emit) {
                emit(duckdb::string_t{value.data(),
                                      static_cast<uint32_t>(value.size())},
                     d + 2);
              });
            }));
        }
        data_dir.Commit(writer);
      }
    }

    auto reader = data_dir.Read();
    ASSERT_EQ(2, reader.size());

    tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    const irs::SegmentWriterOptions options{};
    irs::MergeWriter writer(dir.Directory(), options);
    writer.Reset(reader);
    const auto merged_segment = FlushInto(writer, dir);
    ASSERT_NE(nullptr, merged_segment.segment);
    const auto segment_view = merged_segment.View();
    const auto* segment = &segment_view;
    ASSERT_EQ(2 * kDocs, segment->Docs());
    const auto field =
      tests::FieldOrPath(segment->Base(), paths, kField, "tags");
    ASSERT_EQ(paths, irs::field_limits::IsPath(field));

    const auto dicts = segment->Fields(field);
    ASSERT_EQ(irs::LayoutMembers(irs::DictLayout::JsonList).size(),
              dicts.size());
    for (const auto* dict : dicts) {
      EXPECT_EQ(irs::DictLayout::JsonList, dict->meta().dict.layout);
    }
    const auto docs_of = [&](irs::DictRef dict) {
      std::vector<irs::doc_id_t> docs;
      const auto* terms = segment->Field(field, dict);
      EXPECT_NE(nullptr, terms);
      if (!terms) {
        return docs;
      }
      auto it = terms->iterator();
      while (it->next()) {
        auto postings =
          ::tests::Docs(*terms, it->cookie(), irs::IndexFeatures::None);
        for (auto doc = postings->Next(); !irs::doc_limits::eof(doc);
             doc = postings->Next()) {
          docs.push_back(doc);
        }
      }
      absl::c_sort(docs);
      return docs;
    };
    using Docs = std::vector<irs::doc_id_t>;
    EXPECT_EQ((Docs{0}), docs_of(irs::JsonListLayout::kNulls));
    EXPECT_EQ((Docs{3}), docs_of(irs::JsonListLayout::kNullElements));
    EXPECT_EQ((Docs{2, 4}), docs_of(irs::JsonListLayout::kJsonNulls));
    EXPECT_EQ((Docs{1}), docs_of(irs::JsonListLayout::kFalse));
    EXPECT_EQ((Docs{4}), docs_of(irs::JsonListLayout::kTrue));
    EXPECT_EQ((Docs{1, 4}), docs_of(irs::JsonListLayout::kNumbers));
    EXPECT_EQ((Docs{2, 5}), docs_of(irs::JsonListLayout::kStrings));
    EXPECT_EQ((Docs{2, 5}),
              docs_of(irs::JsonListLayout::Of(irs::DictMember::TextNumbers)));
    EXPECT_EQ((Docs{3, 5}),
              docs_of(irs::JsonListLayout::Of(irs::DictMember::TextFalse)));
    EXPECT_EQ((Docs{0, 4}),
              docs_of(irs::JsonListLayout::Of(irs::DictMember::TextTrue)));
  }
}

TEST_P(MergeWriterTestCase, refuses_segments_with_different_layouts) {
  constexpr irs::field_id kField = 1;
  for (const bool paths : {false, true}) {
    SCOPED_TRACE(paths);
    tests::IndexDir data_dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    for (const auto layout : {irs::DictLayout::Bool, irs::DictLayout::Json}) {
      auto writer = data_dir.Session();
      {
        auto& trx = writer;
        {
          auto doc = trx.Insert(1);
          ASSERT_TRUE(doc);
          ASSERT_TRUE(
            doc.WithMemberDocs(tests::FieldOrPath(doc, paths, kField, "flag"),
                               layout, [&](irs::MemberDocs& docs) {
                                 docs.Push(irs::DictMember::True, doc.DocId());
                               }));
        }
        data_dir.Commit(writer);
      }
    }
    auto reader = data_dir.Read();
    ASSERT_EQ(2, reader.size());

    tests::IndexDir dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
    const irs::SegmentWriterOptions options{};
    irs::MergeWriter writer(dir.Directory(), options);
    writer.Reset(reader);
    ASSERT_SQL_ERROR(FlushInto(writer, dir), ERRCODE_INDEX_CORRUPTED);
  }
}

INSTANTIATE_TEST_SUITE_P(
  merge_writer_test, MergeWriterTestCase,
  ::testing::Combine(::testing::Values(tests::kMemoryDirParam)),
  &MergeWriterTestCase::to_string);
