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

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/index/column_info.hpp"
#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/merged_postings.hpp"
#include "iresearch/index/merge/merged_terms_impl.hpp"
#include "iresearch/index/merge/progress.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/index/merge/support/live_bytes.hpp"
#include "tests/iresearch/index/merge/support/segment_dump.hpp"
#include "tests/iresearch/index/merge/support/segment_gen.hpp"
#include "tests/iresearch/insert_field.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::merge;

std::string Key(std::string_view prefix, size_t n) {
  return absl::StrCat(prefix, absl::Dec(n, absl::kZeroPad6));
}

class TermMergeTest : public ::testing::TestWithParam<size_t> {
 protected:
  void SetUp() override { _writer = OpenWriter(_dir, tests::IndexOptions{}); }

  void AddSegment(std::span<const std::string> ids,
                  std::span<const std::string> tags) {
    auto batch = _writer->Session();
    for (size_t i = 0; i != ids.size(); ++i) {
      auto doc = batch.Insert();
      tests::StringField id{"id", ids[i]};
      id.id = kIdField;
      tests::InsertField(doc, id);
      tests::StringField tag{"tag", tags[i]};
      tag.id = kTagField;
      tests::InsertField(doc, tag);
      tests::TextField<std::string> text{
        "text", absl::StrCat("all word", i % 7, " word", i % 3)};
      text.id = kTextField;
      tests::InsertField(doc, text);
    }
    _writer->Commit(batch);
  }

  std::vector<const irs::SegmentView*> Snapshot() {
    _reader = _writer->GetSnapshot();
    return Segments(_reader);
  }

  tests::IndexDir _dir = MemoryDir();
  std::unique_ptr<Writer> _writer;
  tests::Reader _reader;
};

TEST_P(TermMergeTest, LongRunsAndSharedTermsMatchTheOracle) {
  const auto segments = GetParam();
  for (size_t s = 0; s != segments; ++s) {
    std::vector<std::string> ids;
    std::vector<std::string> tags;
    for (size_t n = 0; n != 2500; ++n) {
      ids.emplace_back(Key(absl::StrCat("s", s, "-"), n));
      tags.emplace_back(Key("tag", s * 700 + n * (s % 3 + 1)));
    }
    AddSegment(ids, tags);
  }
  std::vector<std::string> removed;
  for (size_t n = 0; n < 2500; n += 3) {
    removed.emplace_back(Key("s1-", n));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  ASSERT_EQ(segments, inputs.size());

  irs::FunctionFieldOptions field_options{SketchedColumns,
                                          tests::MakeNormColumnIdProvider(),
                                          duckdb::DEFAULT_ROW_GROUP_SIZE,
                                          {}};
  const irs::SegmentWriterOptions options{
    .field_options = &field_options,
  };
  const auto out = MemoryDir();
  const auto merged = MergeInto(out, inputs, options);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ("", FirstDifference(ExpectedMerge(inputs), Dump(*merged)));
}

INSTANTIATE_TEST_SUITE_P(inputs, TermMergeTest, ::testing::Values(2, 3, 12));

TEST_F(TermMergeTest, TermsThatDifferPastTheirKeyStayApart) {
  using namespace std::string_literals;
  const std::vector<std::string> terms{
    "a",
    "a\0"s,
    "abcdef",
    "abcdef\0"s,
    "abcdef\0\0"s,
    "abcdefg",
    "abcdefg\0"s,
    "abcdefgh",
    "abcdefgh\0"s,
    "abcdefghi",
    "abcdefgi",
    "abcdefh",
    std::string(7, '\xff'),
    std::string(8, '\xff'),
    std::string(9, '\xff'),
    std::string(300, 'x'),
    std::string(300, 'x') + "y",
  };
  constexpr size_t kSegments = 9;
  for (size_t s = 0; s != kSegments; ++s) {
    std::vector<std::string> ids;
    std::vector<std::string> tags;
    for (size_t i = 0; i != terms.size(); ++i) {
      if ((i * 7 + s * 5) % 11 < 4 + s % 4) {
        ids.emplace_back(terms[i]);
        tags.emplace_back(terms[terms.size() - 1 - i]);
      }
    }
    AddSegment(ids, tags);
  }
  const auto inputs = Snapshot();
  ASSERT_EQ(kSegments, inputs.size());
  const auto field_options = tests::FieldOptions();
  const irs::SegmentWriterOptions options{
    .field_options = field_options.get(),
  };
  const auto out = MemoryDir();
  const auto merged = MergeInto(out, inputs, options);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ("", FirstDifference(ExpectedMerge(inputs), Dump(*merged)));
}

TEST_F(TermMergeTest, LiveDocsWithAFieldAreKnownUnlessSomeDeletedDocsLackIt) {
  auto batch = _writer->Session();
  for (size_t i = 0; i != 100; ++i) {
    auto doc = batch.Insert();
    tests::StringField id{"id", Key("id", i)};
    id.id = kIdField;
    tests::InsertField(doc, id);
    if (i % 3 == 0) {
      tests::StringField tag{"tag", Key("tag", i)};
      tag.id = kTagField;
      tests::InsertField(doc, tag);
    }
  }
  _writer->Commit(batch);
  const auto known = [&](irs::field_id field) {
    const auto inputs = Snapshot();
    EXPECT_EQ(1, inputs.size());
    return irs::LiveDocsWith(*inputs.front(), *inputs.front()->Field(field));
  };
  EXPECT_EQ(100, known(kIdField));
  EXPECT_EQ(34, known(kTagField));
  const std::vector<std::string> removed{Key("id", 3), Key("id", 4)};
  RemoveTerms(*_writer, kIdField, removed);
  EXPECT_EQ(98, known(kIdField));
  EXPECT_EQ(std::nullopt, known(kTagField));
}

TEST_F(TermMergeTest, AFinishedIterationHoldsNoTermBuffers) {
#ifndef SERENEDB_HAVE_JEMALLOC
  GTEST_SKIP() << "needs jemalloc's per-thread counters";
#else
  constexpr size_t kDocs = 20000;
  for (size_t s = 0; s != 2; ++s) {
    std::vector<std::string> ids;
    std::vector<std::string> tags;
    for (size_t n = 0; n != kDocs; ++n) {
      ids.emplace_back(Key(absl::StrCat("s", s, "-"), n));
      tags.emplace_back(Key("tag", n));
    }
    AddSegment(ids, tags);
  }
  const auto inputs = Snapshot();
  ASSERT_EQ(2, inputs.size());
  std::vector<irs::DocRemap> remaps;
  remaps.reserve(inputs.size());
  irs::doc_id_t target = 2 * kDocs;
  for (const auto* input : inputs) {
    auto& remap = remaps.emplace_back();
    remap.id_map.resize(input->Docs());
    for (auto& doc : remap.id_map) {
      doc = --target;
    }
  }
  const auto& meta = inputs.front()->Field(kTextField)->meta();
  const auto widest =
    static_cast<int64_t>(irs::ReorderedPostings::EntryBytes(
                           2 * kDocs, 2 * kDocs, meta.index_features) +
                         irs::ReorderedPostings::SpareBytes(2 * kDocs));
  const irs::MergeProgress progress = [] { return true; };
  const auto iterate =
    [&](irs::CompoundTermIterator<irs::ReorderedPostings>& terms) {
      irs::doc_id_t docs[irs::doc_limits::kBlockSize];
      uint32_t freqs[irs::doc_limits::kBlockSize];
      terms.Reset(meta);
      for (size_t i = 0; i != inputs.size(); ++i) {
        terms.Add(*inputs[i]->Field(kTextField), remaps[i]);
      }
      size_t count = 0;
      while (terms.next()) {
        auto& postings = terms.postings();
        while (postings.NextDocs(docs, freqs) != 0) {
        }
        ++count;
      }
      return count;
    };
  irs::CompoundTermIterator<irs::ReorderedPostings> warm{progress};
  ASSERT_LT(0, iterate(warm));
  irs::CompoundTermIterator<irs::ReorderedPostings> terms{progress};
  const auto before = tests::merge::LiveBytes();
  ASSERT_LT(0, iterate(terms));
  EXPECT_LT(tests::merge::LiveBytes() - before, widest / 4);
#endif
}

}  // namespace
