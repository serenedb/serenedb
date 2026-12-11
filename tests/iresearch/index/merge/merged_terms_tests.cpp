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

#include <iresearch/index/column_info.hpp>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/doc_generator.hpp"
#include "index/merge/support/segment_dump.hpp"
#include "index/merge/support/segment_gen.hpp"
#include "insert_field.hpp"
#include "tests_shared.hpp"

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

  irs::FunctionFieldOptions field_options{
    SketchedColumns,
    irs::tests::MakeNormColumnIdProvider(),
    DEFAULT_ROW_GROUP_SIZE,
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

}  // namespace
