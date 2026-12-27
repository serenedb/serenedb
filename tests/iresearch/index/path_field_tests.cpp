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

#include <absl/cleanup/cleanup.h>
#include <absl/container/btree_map.h>
#include <absl/container/btree_set.h>
#include <absl/strings/str_cat.h>

#include <cstdlib>
#include <iresearch/analysis/token_batch.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/analysis/typed_tokenizer_impl.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/formats/column/norm_reader.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/merge/merge_plan.hpp>
#include <iresearch/index/merge/norms_unit.hpp>
#include <iresearch/index/merge_writer.hpp>
#include <iresearch/index/path_fields.hpp>
#include <iresearch/index/path_tree.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "index/doc_generator.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "index/merge/support/segment_gen.hpp"
#include "index_dir.hpp"
#include "insert_field.hpp"
#include "mock_tokenizer.hpp"
#include "postings_cursor.hpp"
#include "tests_shared.hpp"
#include "token_sink_utils.hpp"

namespace {

constexpr irs::field_id kRow = 2;
constexpr irs::field_id kPlain = 3;
constexpr irs::field_id kDoc = 7;
constexpr irs::field_id kMeta = 9;

using Docs = std::vector<irs::doc_id_t>;
using Paths = absl::btree_map<std::string, irs::field_id>;

irs::bytes_view Bytes(std::string_view text) noexcept {
  return irs::ViewCast<irs::byte_type>(text);
}

irs::bstring Step(std::string_view key) {
  irs::bstring path;
  irs::AppendKeyStep(path, key);
  return path;
}

irs::field_id PathOf(const irs::SegmentWriter::Batch& rows, irs::field_id root,
                     std::string_view key) {
  auto& paths = rows.Paths();
  return irs::PathFieldOf(paths.Member(paths.Root(root), key));
}

std::string KeyOf(irs::field_id root, std::string_view path) {
  irs::bstring key;
  irs::AppendPathKey(key, root, Step(path));
  return std::string{irs::ViewCast<char>(irs::bytes_view{key})};
}

void Keyword(const irs::SegmentWriter::Batch& rows, irs::field_id field,
             std::string_view value, irs::doc_id_t row) {
  ASSERT_TRUE(rows.WithField(field, irs::JsonLayout::kStrings,
                             irs::IndexFeatures::None,
                             [&](irs::FieldInverter& inverter) {
                               return inverter.InvertKeywords([&](auto&& emit) {
                                 emit(duckdb::string_t{value}, row);
                               });
                             }));
}

void Tag(const irs::SegmentWriter::Batch& rows, std::string_view tag,
         irs::doc_id_t row) {
  ASSERT_TRUE(rows.WithField(kRow, irs::StringLayout::kStrings,
                             irs::IndexFeatures::None,
                             [&](irs::FieldInverter& inverter) {
                               return inverter.InvertKeywords([&](auto&& emit) {
                                 emit(duckdb::string_t{tag}, row);
                               });
                             }));
}

Docs MemberDocsOf(const irs::Segment& segment, irs::field_id field,
                  irs::DictRef dict) {
  Docs docs;
  const auto* terms = segment.Field(field, dict);
  if (!terms) {
    return docs;
  }
  for (auto it = terms->iterator(); it->next();) {
    auto postings = tests::PostingsOf(*terms, it->cookie());
    irs::doc_id_t block[irs::doc_limits::kBlockSize];
    while (const auto n = postings->NextDocs(block, nullptr)) {
      docs.insert(docs.end(), block, block + n);
    }
  }
  return docs;
}

void MergeAll(const tests::IndexDir& dir,
              const tests::IndexOptions& options = {}) {
  const auto reader = dir.Read();
  std::vector<const irs::SegmentView*> all;
  for (const auto& segment : reader) {
    all.push_back(&segment);
  }
  ASSERT_EQ(all.size(), dir.Merge(all, options));
}

class WithoutField final : public irs::IndexFieldOptions {
 public:
  explicit WithoutField(irs::field_id dropped) noexcept : _dropped{dropped} {}

  irs::ColumnOptions GetColumnOptions(irs::field_id) const final { return {}; }
  irs::field_id GetNormColumnId(irs::field_id id) const final { return id; }
  irs::FieldKind GetFieldKind(irs::field_id id) const final {
    return id == _dropped ? irs::FieldKind::None : irs::FieldKind::Index;
  }

 private:
  irs::field_id _dropped;
};

Docs DocsOf(const irs::Segment& segment, irs::field_id field,
            std::string_view term) {
  Docs docs;
  const auto* terms = segment.Field(field, irs::JsonLayout::kStrings);
  if (!terms) {
    return docs;
  }
  terms->ReadDocs(Bytes(term), [&](irs::doc_id_t doc) {
    docs.push_back(doc);
    return true;
  });
  return docs;
}

Paths PathsOf(const irs::Segment& segment) {
  Paths paths;
  const auto* dict = segment.Field(irs::field_limits::kPaths);
  if (!dict) {
    return paths;
  }
  auto it = dict->iterator();
  while (it->next()) {
    EXPECT_EQ(1, it->cookie().docs_count);
    paths.emplace(
      std::string{irs::ViewCast<char>(it->value())},
      irs::ReadPathField(irs::PathKeyRoot(it->value()), it->cookie()));
  }
  return paths;
}

template<typename Fill>
std::shared_ptr<const irs::Segment> Write(const tests::IndexDir& dir,
                                          bool sealed, Fill&& fill) {
  auto session = dir.Session();
  if (sealed) {
    session.SetHot(irs::NextSegmentId(dir.SegmentIds()));
    fill(session);
    auto piece = session.Seal();
    session.Abort();
    return piece.segment;
  }
  fill(session);
  dir.Commit(session);
  return dir.Read().Written().back().segment;
}

class Repeat final
  : public tests::MockTokenizer<Repeat, irs::TokenTraits{.explicit_pos = true,
                                                         .offsets = true}> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "PathFieldsRepeat";
  }

  void Reset(uint32_t count) noexcept { _count = count; }

  template<irs::TokenLayout Layout>
  bool DoFill(duckdb::string_t value, irs::TokenSink& sink) {
    for (uint32_t n = 0; n != _count; ++n) {
      tests::EmitCopy<Layout>(
        sink, value.AsBytesView(), n + 1,
        irs::Offs{0, static_cast<uint32_t>(value.GetSize())});
    }
    return true;
  }

 private:
  uint32_t _count = 0;
};

struct Text {
  irs::field_id Id() const noexcept { return id; }
  irs::IndexFeatures GetIndexFeatures() const noexcept {
    return irs::kPosOffs | irs::IndexFeatures::Norm;
  }
  irs::analysis::Tokenizer& GetTokens() const noexcept { return *tokens; }
  std::string_view Value() const noexcept { return "text"; }

  irs::field_id id;
  Repeat* tokens;
};

using Norms = std::vector<uint32_t>;

Norms NormsOf(const irs::Segment& segment, irs::field_id field) {
  Norms values;
  const auto* terms = segment.Field(field);
  EXPECT_NE(nullptr, terms);
  if (!terms) {
    return values;
  }
  EXPECT_EQ(field, terms->meta().norm);
  const irs::SegmentView view{segment, nullptr, nullptr, 0};
  const auto norms = view.Norms(terms->meta().norm);
  EXPECT_NE(nullptr, norms);
  if (!norms) {
    return values;
  }
  for (irs::doc_id_t doc = irs::doc_limits::kMin, end = segment.Docs();
       doc != end; ++doc) {
    values.push_back(norms->Get(doc));
  }
  return values;
}

struct MergeCase {
  tests::IndexDir sources{TestEnv::MemoryRoot()};
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<irs::WrittenSegment> written;
  tests::Reader reader;
};

template<typename Fill>
void WriteSource(MergeCase& test, bool pieces, Fill&& fill) {
  auto session = test.sources.Session();
  if (pieces) {
    session.SetHot(irs::NextSegmentId(test.sources.SegmentIds()));
    fill(session);
    test.written.push_back(session.Seal());
  } else {
    fill(session);
    const auto flushed = session.Flush(true);
    test.written.insert(test.written.end(), flushed.begin(), flushed.end());
  }
  session.Abort();
}

irs::WrittenSegment MergeSources(MergeCase& test, bool pieces) {
  test.reader.Add(test.written);
  const tests::IndexOptions options;
  irs::MergeWriter merger{test.dir.Directory(), options.Writer()};
  merger.Reset(test.reader);
  const auto id = irs::NextSegmentId(test.dir.SegmentIds());
  if (pieces) {
    return merger.FlushPiece(id);
  }
  const tests::merge::MergeSession session{1};
  auto merged = merger.Flush(session.Context(), id);
  EXPECT_TRUE(merged);
  return merged ? std::move(*merged) : irs::WrittenSegment{};
}

class PathFieldsTest : public ::testing::TestWithParam<bool> {};

}  // namespace

TEST_P(PathFieldsTest, FindsTheFieldOfEachPath) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto segment = Write(dir, GetParam(), [](irs::SegmentSession& session) {
    auto rows = session.Insert(3);
    const auto row = rows.DocId();
    const auto name = PathOf(rows, kDoc, "name");
    const auto city = PathOf(rows, kDoc, "city");
    const auto meta_name = PathOf(rows, kMeta, "name");
    EXPECT_EQ(name, PathOf(rows, kDoc, "name"));
    Keyword(rows, name, "ann", row);
    Keyword(rows, name, "bob", row + 1);
    Keyword(rows, city, "oslo", row + 2);
    Keyword(rows, meta_name, "ann", row + 1);
    Keyword(rows, kPlain, "plain", row);
  });
  ASSERT_NE(nullptr, segment);

  const auto name = segment->PathField(kDoc, Step("name"));
  const auto city = segment->PathField(kDoc, Step("city"));
  const auto meta_name = segment->PathField(kMeta, Step("name"));
  EXPECT_EQ(irs::PathFieldOf(1), name);
  EXPECT_EQ(irs::PathFieldOf(2), city);
  EXPECT_EQ(irs::PathFieldOf(4), meta_name);
  EXPECT_TRUE(irs::field_limits::IsPath(name));
  EXPECT_FALSE(irs::field_limits::IsPath(kPlain));
  EXPECT_FALSE(irs::field_limits::IsPath(irs::field_limits::kPaths));
  EXPECT_FALSE(irs::field_limits::IsPath(irs::field_limits::invalid()));

  EXPECT_EQ((Docs{0}), DocsOf(*segment, name, "ann"));
  EXPECT_EQ((Docs{1}), DocsOf(*segment, name, "bob"));
  EXPECT_EQ((Docs{2}), DocsOf(*segment, city, "oslo"));
  EXPECT_EQ((Docs{1}), DocsOf(*segment, meta_name, "ann"));
  EXPECT_EQ((Docs{0}), DocsOf(*segment, kPlain, "plain"));

  Paths visited;
  segment->VisitPaths({}, [&](irs::field_id field, irs::bytes_view key) {
    EXPECT_EQ(field,
              segment->PathField(irs::PathKeyRoot(key), irs::PathKeyPath(key)));
    visited.emplace(irs::ViewCast<char>(key), field);
  });
  EXPECT_EQ((Paths{{KeyOf(kDoc, "city"), city},
                   {KeyOf(kDoc, "name"), name},
                   {KeyOf(kMeta, "name"), meta_name}}),
            visited);

  EXPECT_EQ(irs::field_limits::invalid(),
            segment->PathField(kDoc, Step("nam")));
  EXPECT_EQ(irs::field_limits::invalid(),
            segment->PathField(kDoc, Step("names")));
  EXPECT_EQ(irs::field_limits::invalid(),
            segment->PathField(kMeta, Step("city")));
  EXPECT_EQ(irs::field_limits::invalid(),
            segment->PathField(kPlain, Step("name")));

  EXPECT_EQ((Paths{{KeyOf(kDoc, "city"), city},
                   {KeyOf(kDoc, "name"), name},
                   {KeyOf(kMeta, "name"), meta_name}}),
            PathsOf(*segment));
}

TEST_P(PathFieldsTest, ASegmentWithoutPathsHasNoPathDictionary) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto segment = Write(dir, GetParam(), [](irs::SegmentSession& session) {
    auto rows = session.Insert(1);
    PathOf(rows, kDoc, "name");
    Keyword(rows, kPlain, "plain", rows.DocId());
  });
  ASSERT_NE(nullptr, segment);
  EXPECT_EQ(nullptr, segment->Field(irs::field_limits::kPaths));
  EXPECT_EQ(irs::field_limits::invalid(),
            segment->PathField(kDoc, Step("name")));
  EXPECT_EQ((Docs{0}), DocsOf(*segment, kPlain, "plain"));
}

TEST_P(PathFieldsTest, KeepsEveryByteOfAPath) {
  const std::string paths[] = {
    "",
    std::string(1, '\0'),
    std::string{"a\0b", 3},
    "user",
    "username",
    std::string{"user\0name", 9},
    "dot.dot",
    "quo\"te'",
    "\xFF\xFE",
    std::string(300, 'k'),
  };
  const auto value = [](irs::field_id root, size_t path) {
    return absl::StrCat(root, "-", path);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto segment =
    Write(dir, GetParam(), [&](irs::SegmentSession& session) {
      auto rows = session.Insert(static_cast<irs::doc_id_t>(std::size(paths)));
      for (size_t i = 0; i != std::size(paths); ++i) {
        const auto row = rows.DocId() + static_cast<irs::doc_id_t>(i);
        for (const auto root : {kDoc, kMeta}) {
          Keyword(rows, PathOf(rows, root, paths[i]), value(root, i), row);
        }
      }
    });
  ASSERT_NE(nullptr, segment);

  absl::btree_set<irs::field_id> fields;
  for (size_t i = 0; i != std::size(paths); ++i) {
    for (const auto root : {kDoc, kMeta}) {
      SCOPED_TRACE(absl::StrCat("root ", root, ", path ", i));
      const auto field = segment->PathField(root, Step(paths[i]));
      ASSERT_TRUE(irs::field_limits::IsPath(field));
      EXPECT_TRUE(fields.insert(field).second);
      EXPECT_EQ((Docs{irs::doc_limits::kMin + static_cast<irs::doc_id_t>(i)}),
                DocsOf(*segment, field, value(root, i)));
    }
  }
  EXPECT_EQ(2 * std::size(paths), PathsOf(*segment).size());
}

TEST_P(PathFieldsTest, HoldsMorePathsThanRows) {
  const auto path = [](uint32_t i) { return absl::StrCat("path", i); };
  for (const uint32_t count : {1U, 2U, 128U, 129U, 1000U}) {
    SCOPED_TRACE(count);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    const auto segment =
      Write(dir, GetParam(), [&](irs::SegmentSession& session) {
        auto rows = session.Insert(2);
        for (uint32_t i = 0; i != count; ++i) {
          const auto field = PathOf(rows, kDoc, path(i));
          Keyword(rows, field, "first", rows.DocId());
          Keyword(rows, field, "second", rows.DocId() + 1);
        }
      });
    ASSERT_NE(nullptr, segment);

    const auto* dict = segment->Field(irs::field_limits::kPaths);
    ASSERT_NE(nullptr, dict);
    EXPECT_EQ(count, dict->size());
    EXPECT_EQ(count, dict->docs_count());
    for (uint32_t i = 0; i != count; ++i) {
      const auto field = segment->PathField(kDoc, Step(path(i)));
      ASSERT_EQ(irs::PathFieldOf(i + 1), field);
      ASSERT_EQ((Docs{0}), DocsOf(*segment, field, "first"));
      ASSERT_EQ((Docs{1}), DocsOf(*segment, field, "second"));
    }
    EXPECT_EQ(irs::field_limits::invalid(),
              segment->PathField(kDoc, Step(path(count))));
  }
}

TEST_P(PathFieldsTest, KeepsNormsUnderThePathField) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto segment = Write(dir, GetParam(), [](irs::SegmentSession& session) {
    Repeat tokens;
    auto rows = session.Insert(3);
    const auto bio = PathOf(rows, kDoc, "bio");
    const auto note = PathOf(rows, kDoc, "note");
    tokens.Reset(4);
    ASSERT_TRUE(tests::InsertField(rows, rows.DocId(), Text{bio, &tokens}));
    tokens.Reset(2);
    ASSERT_TRUE(tests::InsertField(rows, rows.DocId() + 2, Text{bio, &tokens}));
    tokens.Reset(7);
    ASSERT_TRUE(
      tests::InsertField(rows, rows.DocId() + 1, Text{note, &tokens}));
  });
  ASSERT_NE(nullptr, segment);
  EXPECT_EQ((Norms{4, 0, 2}),
            NormsOf(*segment, segment->PathField(kDoc, Step("bio"))));
  EXPECT_EQ((Norms{0, 7, 0}),
            NormsOf(*segment, segment->PathField(kDoc, Step("note"))));
}

TEST_P(PathFieldsTest, MergesPathFieldsByPath) {
  const bool pieces = GetParam();
  for (const bool stepped : {false, true}) {
    SCOPED_TRACE(stepped ? "one unit per step" : "full steps");
    MergeCase test;
    WriteSource(test, pieces, [](irs::SegmentSession& session) {
      auto rows = session.Insert(2);
      const auto row = rows.DocId();
      const auto name = PathOf(rows, kDoc, "name");
      const auto city = PathOf(rows, kDoc, "city");
      const auto active = PathOf(rows, kDoc, "active");
      Keyword(rows, name, "ann", row);
      Keyword(rows, name, "bob", row + 1);
      Keyword(rows, city, "oslo", row);
      ASSERT_TRUE(rows.WithMemberDocs(
        active, irs::DictLayout::Json, [&](irs::MemberDocs& docs) {
          docs.Push(irs::DictMember::True, row + 1);
        }));
      Keyword(rows, kPlain, "first", row);
    });
    WriteSource(test, pieces, [](irs::SegmentSession& session) {
      auto rows = session.Insert(2);
      const auto row = rows.DocId();
      const auto city = PathOf(rows, kDoc, "city");
      const auto zip = PathOf(rows, kDoc, "zip");
      const auto name = PathOf(rows, kDoc, "name");
      const auto meta_name = PathOf(rows, kMeta, "name");
      const auto active = PathOf(rows, kDoc, "active");
      Keyword(rows, city, "oslo", row);
      Keyword(rows, city, "rome", row + 1);
      Keyword(rows, zip, "0150", row);
      Keyword(rows, name, "ann", row + 1);
      Keyword(rows, meta_name, "meta", row);
      ASSERT_TRUE(rows.WithMemberDocs(
        active, irs::DictLayout::Json, [&](irs::MemberDocs& docs) {
          docs.Push(irs::DictMember::False, row);
          docs.Push(irs::DictMember::True, row + 1);
          docs.Push(irs::DictMember::TextTrue, row);
        }));
      Keyword(rows, kPlain, "second", row + 1);
    });
    if (stepped && !duckdb::FaultPoints::Arm("irs::MergeStepBudget")) {
      GTEST_SKIP() << "built without fault injection";
    }
    const absl::Cleanup disarm = [stepped] {
      if (stepped) {
        duckdb::FaultPoints::Disarm("irs::MergeStepBudget");
      }
    };
    const auto merged = MergeSources(test, pieces);
    ASSERT_NE(nullptr, merged.segment);
    const auto& segment = *merged.segment;
    ASSERT_EQ(4, segment.Docs());

    const auto active = irs::PathFieldOf(0);
    const auto city = irs::PathFieldOf(1);
    const auto name = irs::PathFieldOf(2);
    const auto zip = irs::PathFieldOf(3);
    const auto meta_name = irs::PathFieldOf(4);
    EXPECT_EQ((Paths{{KeyOf(kDoc, "active"), active},
                     {KeyOf(kDoc, "city"), city},
                     {KeyOf(kDoc, "name"), name},
                     {KeyOf(kDoc, "zip"), zip},
                     {KeyOf(kMeta, "name"), meta_name}}),
              PathsOf(segment));
    EXPECT_EQ(name, segment.PathField(kDoc, Step("name")));
    EXPECT_EQ(meta_name, segment.PathField(kMeta, Step("name")));
    EXPECT_EQ(irs::field_limits::invalid(),
              segment.PathField(kMeta, Step("city")));

    EXPECT_EQ((Docs{0, 3}), DocsOf(segment, name, "ann"));
    EXPECT_EQ((Docs{1}), DocsOf(segment, name, "bob"));
    EXPECT_EQ((Docs{0, 2}), DocsOf(segment, city, "oslo"));
    EXPECT_EQ((Docs{3}), DocsOf(segment, city, "rome"));
    EXPECT_EQ((Docs{2}), DocsOf(segment, zip, "0150"));
    EXPECT_EQ((Docs{2}), DocsOf(segment, meta_name, "meta"));
    EXPECT_EQ((Docs{1, 3}),
              MemberDocsOf(segment, active, irs::JsonLayout::kTrue));
    EXPECT_EQ((Docs{2}),
              MemberDocsOf(segment, active, irs::JsonLayout::kFalse));
    EXPECT_EQ((Docs{2}),
              MemberDocsOf(segment, active,
                           irs::JsonLayout::Of(irs::DictMember::TextTrue)));
    EXPECT_EQ((Docs{0}), DocsOf(segment, kPlain, "first"));
    EXPECT_EQ((Docs{3}), DocsOf(segment, kPlain, "second"));
  }
}

TEST_P(PathFieldsTest, MergeCarriesTheNormsOfAPathField) {
  const bool pieces = GetParam();
  MergeCase test;
  WriteSource(test, pieces, [](irs::SegmentSession& session) {
    Repeat tokens;
    auto rows = session.Insert(3);
    const auto bio = PathOf(rows, kDoc, "bio");
    tokens.Reset(4);
    ASSERT_TRUE(tests::InsertField(rows, rows.DocId(), Text{bio, &tokens}));
    tokens.Reset(2);
    ASSERT_TRUE(tests::InsertField(rows, rows.DocId() + 2, Text{bio, &tokens}));
  });
  WriteSource(test, pieces, [](irs::SegmentSession& session) {
    Repeat tokens;
    auto rows = session.Insert(2);
    Keyword(rows, PathOf(rows, kDoc, "age"), "old", rows.DocId());
    const auto bio = PathOf(rows, kDoc, "bio");
    tokens.Reset(5);
    ASSERT_TRUE(tests::InsertField(rows, rows.DocId() + 1, Text{bio, &tokens}));
  });
  const auto merged = MergeSources(test, pieces);
  ASSERT_NE(nullptr, merged.segment);
  const auto& segment = *merged.segment;

  const auto bio = segment.PathField(kDoc, Step("bio"));
  EXPECT_EQ(irs::PathFieldOf(1), bio);
  EXPECT_EQ((Norms{4, 0, 2, 0, 5}), NormsOf(segment, bio));
}

INSTANTIATE_TEST_SUITE_P(Written, PathFieldsTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                           return std::string{info.param ? "Sealed"
                                                         : "Flushed"};
                         });

TEST(PathFieldsSessionTest, NumbersThePathsOfEachSegmentAnew) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto session = dir.Session();
  const auto a = irs::PathFieldOf(1);
  const auto b = irs::PathFieldOf(2);
  const auto unused = irs::PathFieldOf(3);
  {
    auto rows = session.Insert(1);
    EXPECT_EQ(a, PathOf(rows, kDoc, "a"));
    EXPECT_EQ(b, PathOf(rows, kDoc, "b"));
    EXPECT_EQ(unused, PathOf(rows, kDoc, "unused"));
    Keyword(rows, a, "x", rows.DocId());
    Keyword(rows, b, "y", rows.DocId());
  }
  dir.Commit(session);
  const auto second_b = irs::PathFieldOf(1);
  const auto second_c = irs::PathFieldOf(2);
  {
    auto rows = session.Insert(1);
    EXPECT_EQ(second_b, PathOf(rows, kDoc, "b"));
    EXPECT_EQ(second_c, PathOf(rows, kDoc, "c"));
    Keyword(rows, second_b, "y", rows.DocId());
    Keyword(rows, second_c, "z", rows.DocId());
  }
  dir.Commit(session);

  const auto reader = dir.Read();
  ASSERT_EQ(2, reader.size());
  const auto& first = reader[0].Base();
  const auto& second = reader[1].Base();
  EXPECT_EQ((Paths{{KeyOf(kDoc, "a"), a}, {KeyOf(kDoc, "b"), b}}),
            PathsOf(first));
  EXPECT_EQ((Paths{{KeyOf(kDoc, "b"), second_b}, {KeyOf(kDoc, "c"), second_c}}),
            PathsOf(second));
  EXPECT_EQ(irs::field_limits::invalid(),
            first.PathField(kDoc, Step("unused")));
  EXPECT_TRUE(first.Fields(unused).empty());
  EXPECT_EQ(irs::field_limits::invalid(), second.PathField(kDoc, Step("a")));
  EXPECT_EQ((Docs{0}), DocsOf(first, a, "x"));
  EXPECT_EQ((Docs{0}), DocsOf(first, b, "y"));
  EXPECT_EQ((Docs{0}), DocsOf(second, second_b, "y"));
  EXPECT_EQ((Docs{}), DocsOf(second, second_b, "x"));
  EXPECT_EQ((Docs{0}), DocsOf(second, second_c, "z"));
  EXPECT_TRUE(second.Fields(unused).empty());

  MergeAll(dir);
  const auto merged = dir.Read();
  ASSERT_EQ(1, merged.size());
  const auto& segment = merged[0].Base();
  const auto merged_a = irs::PathFieldOf(0);
  const auto merged_b = irs::PathFieldOf(1);
  const auto merged_c = irs::PathFieldOf(2);
  EXPECT_EQ((Paths{{KeyOf(kDoc, "a"), merged_a},
                   {KeyOf(kDoc, "b"), merged_b},
                   {KeyOf(kDoc, "c"), merged_c}}),
            PathsOf(segment));
  EXPECT_EQ((Docs{0}), DocsOf(segment, merged_a, "x"));
  EXPECT_EQ((Docs{0, 1}), DocsOf(segment, merged_b, "y"));
  EXPECT_EQ((Docs{1}), DocsOf(segment, merged_c, "z"));
}

TEST(PathFieldsSessionTest, RefusesAPathThatNamesTwoFields) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto key = KeyOf(kDoc, "name");
  const auto segment = Write(dir, false, [&](irs::SegmentSession& session) {
    auto rows = session.Insert(2);
    ASSERT_TRUE(rows.WithField(
      irs::field_limits::kPaths, irs::StringLayout::kStrings,
      irs::IndexFeatures::None, [&](irs::FieldInverter& inverter) {
        return inverter.InvertKeywords([&](auto&& emit) {
          emit(duckdb::string_t{key}, rows.DocId());
          emit(duckdb::string_t{key}, rows.DocId() + 1);
        });
      }));
  });
  ASSERT_NE(nullptr, segment);
  ASSERT_SQL_ERROR(segment->PathField(kDoc, Step("name")),
                   ERRCODE_INDEX_CORRUPTED);
}

TEST(PathFieldsSessionTest, FindsNoPathInASegmentWithoutAny) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto segment = Write(dir, false, [&](irs::SegmentSession& session) {
    auto rows = session.Insert(1);
    Tag(rows, "a", rows.DocId());
  });
  ASSERT_NE(nullptr, segment);
  EXPECT_EQ(irs::field_limits::invalid(),
            segment->PathField(kDoc, Step("name")));
  segment->VisitPaths({},
                      [](irs::field_id, irs::bytes_view) { ADD_FAILURE(); });
}

TEST(PathFieldsSessionTest, MergeDropsAPathWhoseRowsAreDeleted) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    auto session = dir.Session();
    {
      auto rows = session.Insert(2);
      const auto row = rows.DocId();
      Tag(rows, "a", row);
      Tag(rows, "b", row + 1);
      Keyword(rows, PathOf(rows, kDoc, "alone"), "x", row);
      Keyword(rows, PathOf(rows, kDoc, "both"), "y", row + 1);
    }
    dir.Commit(session);
  }
  {
    auto session = dir.Session();
    {
      auto rows = session.Insert(1);
      Tag(rows, "c", rows.DocId());
      Keyword(rows, PathOf(rows, kDoc, "both"), "z", rows.DocId());
    }
    dir.Commit(session);
  }
  tests::Remove(dir, tests::Terms{.field = kRow, .values = {"a"}});
  MergeAll(dir);

  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& segment = reader[0].Base();
  ASSERT_EQ(2, segment.Docs());
  const auto both = irs::PathFieldOf(1);
  EXPECT_EQ((Paths{{KeyOf(kDoc, "both"), both}}), PathsOf(segment));
  EXPECT_EQ(irs::field_limits::invalid(),
            segment.PathField(kDoc, Step("alone")));
  EXPECT_TRUE(segment.Fields(irs::PathFieldOf(0)).empty());
  EXPECT_EQ((Docs{0}), DocsOf(segment, both, "y"));
  EXPECT_EQ((Docs{1}), DocsOf(segment, both, "z"));
}

TEST(PathFieldsSessionTest, MergeDropsThePathsOfADroppedField) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    auto session = dir.Session();
    {
      auto rows = session.Insert(1);
      const auto row = rows.DocId();
      Keyword(rows, PathOf(rows, kDoc, "name"), "ann", row);
      Keyword(rows, PathOf(rows, kMeta, "name"), "meta", row);
    }
    dir.Commit(session);
  }
  tests::IndexOptions options;
  options.fields = std::make_shared<const WithoutField>(kMeta);
  MergeAll(dir, options);

  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& segment = reader[0].Base();
  const auto name = irs::PathFieldOf(0);
  EXPECT_EQ((Paths{{KeyOf(kDoc, "name"), name}}), PathsOf(segment));
  EXPECT_EQ(irs::field_limits::invalid(),
            segment.PathField(kMeta, Step("name")));
  EXPECT_TRUE(segment.Fields(irs::PathFieldOf(1)).empty());
  EXPECT_EQ((Docs{0}), DocsOf(segment, name, "ann"));
}

TEST(PathFieldsSessionTest, MergesAMergedSegmentAgain) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto write = [&](std::string_view path, std::string_view value) {
    auto session = dir.Session();
    {
      auto rows = session.Insert(1);
      Keyword(rows, PathOf(rows, kDoc, path), value, rows.DocId());
    }
    dir.Commit(session);
  };
  write("b", "x");
  write("a", "y");
  MergeAll(dir);
  write("c", "z");
  write("a", "w");
  MergeAll(dir);

  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& segment = reader[0].Base();
  ASSERT_EQ(4, segment.Docs());
  const auto a = irs::PathFieldOf(0);
  const auto b = irs::PathFieldOf(1);
  const auto c = irs::PathFieldOf(2);
  EXPECT_EQ(
    (Paths{
      {KeyOf(kDoc, "a"), a}, {KeyOf(kDoc, "b"), b}, {KeyOf(kDoc, "c"), c}}),
    PathsOf(segment));
  EXPECT_EQ((Docs{1}), DocsOf(segment, a, "y"));
  EXPECT_EQ((Docs{3}), DocsOf(segment, a, "w"));
  EXPECT_EQ((Docs{0}), DocsOf(segment, b, "x"));
  EXPECT_EQ((Docs{2}), DocsOf(segment, c, "z"));
}

TEST(PathFieldsSessionTest, RarePathsMergeTheirNormsInSharedUnits) {
  constexpr uint32_t kRows = 6'400;
  constexpr uint32_t kKeys = 241;
  constexpr uint32_t kDense = 230;
  constexpr uint32_t kLargest = 240;
  const auto key = [](uint32_t path) {
    return absl::StrCat(absl::Dec(path, absl::kZeroPad3));
  };
  const auto length = [](uint32_t path, uint32_t row) -> uint32_t {
    if (path == kDense) {
      return 1 + row % 7;
    }
    const uint32_t every = path == kLargest ? 100 : 200;
    return row % every == path % every ? 1 + (row / every + path) % 5 : 0;
  };
  MergeCase test;
  for (const bool reversed : {false, true}) {
    WriteSource(test, false, [&](irs::SegmentSession& session) {
      Repeat tokens;
      auto rows = session.Insert(kRows);
      for (uint32_t i = 0; i != kKeys; ++i) {
        const auto path = reversed ? kKeys - 1 - i : i;
        const auto field = PathOf(rows, kDoc, key(path));
        for (uint32_t row = 0; row != kRows; ++row) {
          const auto count = length(path, row);
          if (count == 0) {
            continue;
          }
          tokens.Reset(count);
          ASSERT_TRUE(tests::InsertField(
            rows, rows.DocId() + static_cast<irs::doc_id_t>(row),
            Text{field, &tokens}));
        }
      }
    });
  }
  test.reader.Add(test.written);
  ASSERT_EQ(2, test.reader.size());
  auto inputs = irs::MakeMergeDocMap(test.reader);
  const tests::IndexOptions options;
  const auto planned = tests::merge::PlanMerge(test.dir, options.Writer());
  irs::MergePlan plan{
    test.dir.Directory(), *planned.tracker, inputs, planned.options, {}};
  ASSERT_TRUE(tests::merge::PreparePlan(plan, 1));

  const auto sources = irs::MergeSources(inputs);
  const auto bytes = [&](uint32_t path) {
    return irs::NormMergeBytes(
      irs::MergedDocOrder::Concatenated,
      irs::PlannedNorms(sources, irs::PathFieldOf(path)), plan.Docs(),
      sources.size());
  };
  EXPECT_LT(bytes(kDense + 1), bytes(kLargest));
  const struct {
    uint32_t first;
    uint32_t largest;
    uint64_t cost;
  } expected[] = {
    {.first = 0, .largest = 0, .cost = 200 * 64},
    {.first = 200, .largest = 200, .cost = 30 * 64},
    {.first = kDense, .largest = kDense, .cost = 2 * kRows},
    {.first = kDense + 1, .largest = kLargest, .cost = 9 * 64 + 128},
  };
  const auto units = plan.Units();
  ASSERT_LT(std::size(expected), units.size());
  for (size_t i = 0; i != std::size(expected); ++i) {
    SCOPED_TRACE(i);
    EXPECT_EQ(irs::MergeUnitKind::Norms, units[i].kind);
    EXPECT_EQ(irs::PathFieldOf(expected[i].first), units[i].id);
    EXPECT_EQ(expected[i].cost, units[i].cost);
    EXPECT_EQ(bytes(expected[i].largest), units[i].memory);
  }
  EXPECT_NE(irs::MergeUnitKind::Norms, units[std::size(expected)].kind);

  ASSERT_TRUE(tests::merge::ExecutePlan(plan));
  const auto merged = tests::merge::OpenMerged(test.dir, planned, plan);
  ASSERT_NE(nullptr, merged);
  for (uint32_t path = 0; path != kKeys; ++path) {
    SCOPED_TRACE(path);
    const auto field = merged->Base().PathField(kDoc, Step(key(path)));
    ASSERT_EQ(irs::PathFieldOf(path), field);
    const auto norms = NormsOf(merged->Base(), field);
    ASSERT_EQ(2 * kRows, norms.size());
    for (uint32_t row = 0; row != norms.size(); ++row) {
      ASSERT_EQ(length(path, row % kRows), norms[row]) << "row " << row;
    }
  }
}

TEST(PathFieldsSessionTest, MergeRefusesABrokenPathDictionary) {
  for (const bool short_key : {true, false}) {
    SCOPED_TRACE(short_key);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    const auto key = short_key ? std::string{"short"} : KeyOf(kDoc, "name");
    {
      auto session = dir.Session();
      {
        auto rows = session.Insert(2);
        ASSERT_TRUE(rows.WithField(
          irs::field_limits::kPaths, irs::StringLayout::kStrings,
          irs::IndexFeatures::None, [&](irs::FieldInverter& inverter) {
            return inverter.InvertKeywords([&](auto&& emit) {
              emit(duckdb::string_t{key}, rows.DocId());
              emit(duckdb::string_t{key}, rows.DocId() + 1);
            });
          }));
      }
      dir.Commit(session);
    }
    const auto reader = dir.Read();
    tests::IndexDir merged_dir{TestEnv::MemoryRoot()};
    const tests::IndexOptions options;
    irs::MergeWriter merger{merged_dir.Directory(), options.Writer()};
    merger.Reset(reader);
    const tests::merge::MergeSession session{1};
    ASSERT_SQL_ERROR(merger.Flush(session.Context(),
                                  irs::NextSegmentId(merged_dir.SegmentIds())),
                     ERRCODE_INDEX_CORRUPTED);
  }
}

TEST(PathFieldsSessionTest, HoldsAHundredThousandPaths) {
  if (!std::getenv("SDB_LONG_TESTS")) {
    GTEST_SKIP() << "too long for a PR run: test.py --long-tests runs it";
  }
  constexpr uint32_t kCount = 100'000;
  const auto path = [](uint32_t i) { return absl::StrCat("path", i); };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto segment = Write(dir, false, [&](irs::SegmentSession& session) {
    auto rows = session.Insert(2);
    for (uint32_t i = 0; i != kCount; ++i) {
      const auto field = PathOf(rows, kDoc, path(i));
      Keyword(rows, field, "first", rows.DocId());
      Keyword(rows, field, "second", rows.DocId() + 1);
    }
  });
  ASSERT_NE(nullptr, segment);
  for (uint32_t i = 0; i != kCount; ++i) {
    const auto field = segment->PathField(kDoc, Step(path(i)));
    ASSERT_EQ(irs::PathFieldOf(i + 1), field);
    ASSERT_EQ((Docs{1}), DocsOf(*segment, field, "second"));
  }
}
