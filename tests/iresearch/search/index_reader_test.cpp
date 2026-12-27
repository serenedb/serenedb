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

#include <initializer_list>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/formats/index/field_groups.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/segment.hpp>
#include <iresearch/index/segment_list.hpp>
#include <iresearch/index/segment_meta.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/storage_versions.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iterator>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "filter_test_case_base.hpp"
#include "formats/column/test_cs_helpers.hpp"
#include "hook_file_system.hpp"
#include "index/doc_generator.hpp"
#include "index_dir.hpp"
#include "insert_field.hpp"
#include "postings_cursor.hpp"
#include "storage_versions.hpp"
#include "tests_shared.hpp"

namespace {

[[maybe_unused]] inline constexpr irs::field_id kName =
  tests::FieldIdFor("name");
[[maybe_unused]] inline constexpr irs::field_id kSeq = tests::FieldIdFor("seq");
[[maybe_unused]] inline constexpr irs::field_id kSame =
  tests::FieldIdFor("same");
[[maybe_unused]] inline constexpr irs::field_id kDuplicated =
  tests::FieldIdFor("duplicated");
[[maybe_unused]] inline constexpr irs::field_id kPrefix =
  tests::FieldIdFor("prefix");
[[maybe_unused]] inline constexpr irs::field_id kValue =
  tests::FieldIdFor("value");

void CommitNames(const tests::IndexDir& dir,
                 std::initializer_list<std::string_view> names,
                 std::optional<irs::IndexFeatures> indexed) {
  auto session = dir.Session();
  for (const auto name : names) {
    tests::StringField field{"name", name};
    field.id = kName;
    auto doc = session.Insert();
    if (indexed) {
      field.index_features = *indexed;
      ASSERT_TRUE(tests::InsertField(doc, field));
    }
    irs::tests::StoreFieldAt(*doc.Columns(), kName, doc.DocId(), field);
  }
  dir.Commit(session);
}

std::shared_ptr<const irs::SegmentDirectory> Unowned(const tests::IndexDir& dir,
                                                     duckdb::FileSystem& fs) {
  return std::make_shared<const irs::SegmentDirectory>(
    fs, dir.Root(), nullptr, std::make_shared<irs::HnswBases>(), false);
}

irs::Segment Reopen(const tests::IndexDir& dir, duckdb::FileSystem& fs,
                    const irs::SegmentView& segment) {
  return irs::Segment{Unowned(dir, fs), segment.Base().Entry()};
}

std::string CorruptionOf(const tests::IndexDir& dir,
                         const irs::SegmentView& segment) {
  const auto reopened = Reopen(dir, dir.Fs(), segment);
  try {
    reopened.Column(kName);
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, ERRCODE_INDEX_CORRUPTED) << e.what();
    return std::string{e.message()};
  }
  return {};
}

}  // namespace

TEST(segment_test, open_segment_without_files) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto id = irs::NextSegmentId(dir.SegmentIds());
  auto& tracker = dir.Tracker(irs::FileName(id));
  irs::WriteSegment(tracker, {}, [](duckdb::BinarySerializer&) {});
  const irs::Segment segment{dir.Directory(),
                             {.files = tracker.Written(id),
                              .rows = 0,
                              .version = irs::BuildVersions().written}};
  ASSERT_EQ(0, segment.Docs());
  ASSERT_EQ(irs::kSegFile, segment.Files().kinds);
  ASSERT_TRUE(segment.Reader().Columns().empty());
  ASSERT_TRUE(segment.FieldIds().empty());
}

TEST(segment_test, writes_only_files_with_data) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  constexpr auto kPositions =
    irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
  CommitNames(dir, {"A", "B"}, std::nullopt);
  CommitNames(dir, {"A", "B"}, irs::IndexFeatures::None);
  CommitNames(dir, {"A", "B", "A", "B", "A"}, irs::IndexFeatures::None);
  CommitNames(dir, {"A", "B"}, kPositions);

  const auto reader = dir.Read();
  ASSERT_EQ(4, reader.size());
  EXPECT_EQ(irs::kColFile | irs::kSegFile, reader[0].Base().Files().kinds);
  EXPECT_EQ(irs::kColFile | irs::kIdxFile | irs::kSegFile,
            reader[1].Base().Files().kinds);
  EXPECT_EQ(irs::kColFile | irs::kIdxFile | irs::kDocFile | irs::kSegFile,
            reader[2].Base().Files().kinds);
  EXPECT_EQ(irs::kColFile | irs::kIdxFile | irs::kPosFile | irs::kSegFile,
            reader[3].Base().Files().kinds);
  size_t written = 0;
  for (const auto& segment : reader) {
    for (const auto& name :
         tests::FilesOf(segment, segment.Base().Files().kinds)) {
      EXPECT_TRUE(dir.Has(name)) << name;
      ++written;
    }
  }
  EXPECT_EQ(written, dir.Files().size());
}

TEST(segment_test, opens_files_on_first_use) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  CommitNames(dir, {"A", "B", "A", "B", "A"}, irs::IndexFeatures::None);
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& written = reader[0];
  ASSERT_EQ(irs::kColFile | irs::kIdxFile | irs::kDocFile | irs::kSegFile,
            written.Base().Files().kinds);

  tests::OpenedFiles fs{dir.Fs()};
  const auto segment = Reopen(dir, fs, written);
  EXPECT_EQ(5, segment.Docs());
  EXPECT_EQ(written.Base().Files(), segment.Files());
  EXPECT_EQ(std::set<std::string>{}, fs.Take());

  ASSERT_NE(nullptr, segment.Column(kName));
  EXPECT_EQ(tests::FilesOf(written, written.Base().Files().kinds), fs.Take());

  const auto* field = segment.Field(kName);
  ASSERT_NE(nullptr, field);
  EXPECT_EQ(2, field->size());
  EXPECT_NE(nullptr, segment.Column(kName));
  EXPECT_EQ(std::set<std::string>{}, fs.Take());
}

TEST(segment_test, reads_its_segment_file_on_first_use) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  CommitNames(dir, {"A", "B", "A"}, irs::IndexFeatures::None);
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& written = reader[0];
  const auto& files = written.Base().Files();

  tests::OpenedFiles fs{dir.Fs()};
  const auto directory = Unowned(dir, fs);
  const irs::Segment segment{directory,
                             {.files = files,
                              .rows = written.Docs(),
                              .version = written.Base().Entry().version}};
  EXPECT_EQ(3, segment.Docs());
  EXPECT_EQ(files, segment.Files());
  EXPECT_EQ(std::set<std::string>{}, fs.Take());

  const auto* field = segment.Field(kName);
  ASSERT_NE(nullptr, field);
  EXPECT_EQ(2, field->size());
  EXPECT_EQ(tests::FilesOf(written, files.kinds), fs.Take());

  auto absent = files;
  absent.id = written.Id() + 1;
  absent.ids[irs::KindIndex(irs::kSegFile)] = absent.id;
  const irs::Segment missing{
    directory,
    {.files = absent, .rows = 3, .version = written.Base().Entry().version}};
  EXPECT_ANY_THROW(missing.Column(kName));
  EXPECT_ANY_THROW(missing.Field(kName));
  EXPECT_FALSE(missing.Opened());
  EXPECT_ANY_THROW(missing.Column(kName));
}

TEST(segment_test, releases_the_files_of_a_segment_never_read) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  CommitNames(dir, {"A", "B", "A", "B", "A"}, irs::IndexFeatures::None);
  const auto written = dir.Files();
  ASSERT_EQ(4, written.size());
  auto reopened = dir.Reopen();
  ASSERT_EQ(1, reopened.Read().size());
  ASSERT_FALSE(reopened.Read()[0].Base().Opened());
  reopened.Clear();
  EXPECT_EQ(written.size(), reopened.RemoveReleased());
  EXPECT_TRUE(dir.Files().empty());
}

TEST(segment_test, reads_its_segment_file_once) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  CommitNames(dir, {"A", "B", "A"}, irs::IndexFeatures::None);
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& written = reader[0];

  tests::OpenedFiles fs{dir.Fs()};
  const auto segment = Reopen(dir, fs, written);
  ASSERT_NE(nullptr, segment.Field(kName));
  EXPECT_EQ(tests::FilesOf(written, written.Base().Files().kinds), fs.Take());
  ASSERT_NE(nullptr, segment.Column(kName));
  EXPECT_EQ(std::set<std::string>{}, fs.Take());
}

TEST(segment_test, a_boolean_reads_only_the_groups_of_its_fields) {
  constexpr irs::field_id kFields = irs::kFieldsPerGroup + 1;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    auto session = dir.Session();
    for (const auto* value : {"A", "B"}) {
      auto doc = session.Insert();
      for (irs::field_id id = 1; id <= kFields; ++id) {
        tests::StringField field{"name", value};
        field.id = id;
        field.index_features = irs::IndexFeatures::None;
        ASSERT_TRUE(tests::InsertField(doc, field));
      }
    }
    dir.Commit(session);
  }
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& files = reader[0].Base().Files();
  ASSERT_EQ(0, files.kinds & irs::kDocFile);

  const auto second_group = [&] {
    const auto meta = dir.ReadMeta(files);
    const auto& fields = meta.terms.fields;
    EXPECT_EQ(2, fields.ends.size());
    return meta.groups + fields.offset + fields.ends.front();
  }();
  const auto name = *tests::FilesOf(reader[0], irs::kSegFile).begin();
  auto bytes = dir.ReadWhole(name);
  ASSERT_LT(second_group, bytes.size());
  bytes[second_group] ^= 1;
  auto out = dir.Create(name);
  out->WriteData(bytes.data(), bytes.size());
  out->Close();

  const auto reopened = Reopen(dir, dir.Fs(), reader[0]);
  const irs::SegmentView segment{reopened, nullptr, nullptr, 0};
  using Docs = std::vector<irs::doc_id_t>;
  const auto matches = [&](irs::Occur first, irs::Occur second,
                           std::string_view value) {
    irs::BooleanFilter filter;
    const auto add = [&](irs::field_id id, std::string_view term,
                         irs::Occur occur) {
      filter.Add(
        irs::TermClause{
          .field = {.id = id},
          .dict = irs::StringLayout::kStrings,
          .term = irs::bstring{irs::ViewCast<irs::byte_type>(term)},
        },
        occur);
    };
    add(1, "A", first);
    add(2, value, second);
    if (first == irs::Occur::Should) {
      filter.SetMinShouldMatch(1);
    }
    const tests::PreparedFilter prepared{filter, segment};
    const auto docs = prepared.Execute(0);
    Docs found;
    while (!irs::doc_limits::eof(docs->Next())) {
      found.push_back(docs->Value());
    }
    return found;
  };
  using enum irs::Occur;
  EXPECT_EQ((Docs{0}), matches(Must, Must, "A"));
  EXPECT_EQ((Docs{0, 1}), matches(Should, Should, "B"));
  EXPECT_EQ((Docs{0}), matches(Must, MustNot, "B"));
  ASSERT_SQL_ERROR(segment.Field(kFields), ERRCODE_INDEX_CORRUPTED);
}

TEST(segment_test, reads_files_at_recorded_sizes) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  CommitNames(dir, {"A", "B", "A", "B", "A"}, irs::IndexFeatures::None);
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& segment = reader[0];
  const auto files = segment.Base().Files();
  ASSERT_EQ(irs::kColFile | irs::kIdxFile | irs::kDocFile | irs::kSegFile,
            files.kinds);
  for (const auto kind :
       {irs::kColFile, irs::kIdxFile, irs::kDocFile, irs::kSegFile}) {
    const auto name = *tests::FilesOf(segment, kind).begin();
    EXPECT_EQ(dir.Open(name, duckdb::MappedFileAccess::NORMAL)->GetSize(),
              files.Size(kind))
      << name;
  }
  EXPECT_NO_THROW(dir.ReadMeta(segment.Base().Files()));
  EXPECT_EQ("", CorruptionOf(dir, segment));

  for (const auto kind : {irs::kColFile, irs::kSegFile}) {
    const auto name = *tests::FilesOf(segment, kind).begin();
    const auto original = dir.ReadWhole(name);
    auto longer = original;
    longer.push_back(0);
    const auto rewrite = [&](const irs::bstring& bytes) {
      auto out = dir.Create(name);
      out->WriteData(bytes.data(), bytes.size());
      out->Close();
    };
    rewrite(longer);
    const auto size_error = CorruptionOf(dir, segment);
    EXPECT_NE(std::string::npos,
              size_error.find("but its segment recorded it as"))
      << name << ": " << size_error;
    EXPECT_NE(std::string::npos, size_error.find(name))
      << name << ": " << size_error;
    rewrite(original);
  }
  EXPECT_EQ("", CorruptionOf(dir, segment));
}

TEST(segment_test, segment_list_round_trip) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  CommitNames(dir, {"A", "B", "A"}, irs::IndexFeatures::None);
  CommitNames(dir, {"C"}, std::nullopt);
  const auto reader = dir.Read();
  ASSERT_EQ(2, reader.size());
  std::vector<const irs::Segment*> listed;
  for (const auto& segment : reader) {
    listed.push_back(&segment.Base());
  }
  const auto opened =
    irs::OpenSegmentList(Unowned(dir, dir.Fs()), irs::WriteSegmentList(listed));
  ASSERT_EQ(listed.size(), opened.size());
  for (size_t i = 0; i != listed.size(); ++i) {
    EXPECT_EQ(listed[i]->Files(), opened[i]->Files());
    EXPECT_EQ(listed[i]->Docs(), opened[i]->Docs());
    EXPECT_EQ(listed[i]->Entry().version, opened[i]->Entry().version);
    EXPECT_NE(nullptr, opened[i]->Column(kName));
  }

  std::string newer;
  {
    const tests::FakeBuild build{2, 1, 2};
    newer = irs::WriteSegmentList(listed);
  }
  const tests::FakeBuild older{1, 1, 1};
  try {
    irs::OpenSegmentList(Unowned(dir, dir.Fs()), newer);
    ADD_FAILURE() << "opened a segment list of a newer storage version";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, ERRCODE_FEATURE_NOT_SUPPORTED) << e.what();
    EXPECT_NE(std::string::npos, std::string_view{e.what()}.find(
                                   "segment list has storage version sdb_v2"))
      << e.what();
  }
  const tests::FakeBuild newest{2, 2, 2};
  try {
    irs::OpenSegmentList(Unowned(dir, dir.Fs()), newer);
    ADD_FAILURE() << "opened a segment of a storage version no longer read";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, ERRCODE_FEATURE_NOT_SUPPORTED) << e.what();
    EXPECT_NE(std::string::npos,
              std::string_view{e.what()}.find(
                "segment " + irs::FileName(listed.front()->Id()) +
                " has storage version sdb_v1"))
      << e.what();
  }
}

TEST(segment_test, open) {
  tests::JsonDocGenerator gen(TestBase::resource("simple_sequential.json"),
                              &tests::GenericJsonFieldFactory);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    auto session = dir.Session();
    for (size_t i = 0; i != 5; ++i) {
      const tests::Document* src = gen.next();
      ASSERT_NE(nullptr, src);
      auto d = session.Insert();
      ASSERT_TRUE(
        tests::InsertFields(d, src->indexed.begin(), src->indexed.end()));
      const auto* name =
        dynamic_cast<const tests::StringField*>(src->stored.get_by_id(kName));
      if (name) {
        irs::tests::StoreFieldAt(*d.Columns(), kName, d.DocId(), *name);
      }
    }
    dir.Commit(session);
  }

  // check segment
  {
    const auto reader = dir.Read();
    ASSERT_EQ(1, reader.size());
    const auto opened = Reopen(dir, dir.Fs(), reader[0]);
    const irs::SegmentView segment{opened, nullptr, nullptr, 0};
    ASSERT_EQ(5, segment.Docs());
    ASSERT_EQ(5, segment.LiveDocs());

    const auto* column = segment.Column(kName);
    ASSERT_NE(nullptr, column);
    irs::tests::BlobPointReader values{segment, *column};

    // read documents
    ASSERT_EQ("A", irs::tests::ReadStoredStr<std::string_view>(values, 0));
    ASSERT_EQ("B", irs::tests::ReadStoredStr<std::string_view>(values, 1));
    ASSERT_EQ("C", irs::tests::ReadStoredStr<std::string_view>(values, 2));
    ASSERT_EQ("D", irs::tests::ReadStoredStr<std::string_view>(values, 3));
    ASSERT_EQ("E", irs::tests::ReadStoredStr<std::string_view>(values, 4));

    ASSERT_TRUE(values.IsNull(5));  // read invalid document

    // check field ids
    {
      auto ids = segment.FieldIds();
      ASSERT_EQ(6, ids.size());
      // Ids are sorted ascending; doc-generator assigns ids via the fixture,
      // not by name. Without a real catalog we only check the count here.
    }

    // check live docs
    {
      auto it = segment.DocsIterator();
      ASSERT_EQ(0, it->Next());
      ASSERT_EQ(1, it->Next());
      ASSERT_EQ(2, it->Next());
      ASSERT_EQ(3, it->Next());
      ASSERT_EQ(4, it->Next());
      ASSERT_TRUE(irs::doc_limits::eof(it->Next()));
      ASSERT_TRUE(irs::doc_limits::eof(it->Next()));
    }

    // check field metadata
    {
      {
        ASSERT_EQ(6, segment.FieldIds().size());
      }

      // check field
      {
        constexpr irs::field_id id = kName;
        auto field = segment.Field(id);
        ASSERT_EQ(id, field->meta().id);

        // check terms
        auto terms = segment.Field(id);
        ASSERT_NE(nullptr, terms);

        ASSERT_EQ(5, terms->size());
        ASSERT_EQ(5, terms->docs_count());
        ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("A")),
                  (terms->min)());
        ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("E")),
                  (terms->max)());

        auto term = terms->iterator();

        // check term: A
        {
          ASSERT_TRUE(term->next());
          ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("A")),
                    term->value());

          // check docs
          {
            auto docs =
              tests::Docs(*terms, term->cookie(), irs::IndexFeatures::None);
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(0, docs->Value());
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
          }
        }

        // check term: B
        {
          ASSERT_TRUE(term->next());
          ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("B")),
                    term->value());

          // check docs
          {
            auto docs =
              tests::Docs(*terms, term->cookie(), irs::IndexFeatures::None);
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(1, docs->Value());
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
          }
        }

        // check term: C
        {
          ASSERT_TRUE(term->next());
          ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("C")),
                    term->value());

          // check docs
          {
            auto docs =
              tests::Docs(*terms, term->cookie(), irs::IndexFeatures::None);
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(2, docs->Value());
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
          }
        }

        // check term: D
        {
          ASSERT_TRUE(term->next());
          ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("D")),
                    term->value());

          // check docs
          {
            auto docs =
              tests::Docs(*terms, term->cookie(), irs::IndexFeatures::None);
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(3, docs->Value());
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
          }
        }

        // check term: E
        {
          ASSERT_TRUE(term->next());
          ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("E")),
                    term->value());

          // check docs
          {
            auto docs =
              tests::Docs(*terms, term->cookie(), irs::IndexFeatures::None);
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(4, docs->Value());
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
          }
        }

        ASSERT_FALSE(term->next());
      }

      // check field
      {
        constexpr irs::field_id id = kSeq;  // "seq"
        constexpr auto kNumeric = irs::NumericLayout::kNumbers;
        auto field = segment.Field(id, kNumeric);
        ASSERT_NE(nullptr, field);
        ASSERT_EQ(id, field->meta().id);

        // check terms
        auto terms = segment.Field(id, kNumeric);
        ASSERT_NE(nullptr, terms);
      }

      // check field
      {
        constexpr irs::field_id id = kSame;  // "same"
        auto field = segment.Field(id);
        ASSERT_EQ(id, field->meta().id);

        // check terms
        auto terms = segment.Field(id);
        ASSERT_NE(nullptr, terms);
        ASSERT_EQ(1, terms->size());
        ASSERT_EQ(5, terms->docs_count());
        ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("xyz")),
                  (terms->min)());
        ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("xyz")),
                  (terms->max)());

        auto term = terms->iterator();

        // check term: xyz
        {
          ASSERT_TRUE(term->next());
          ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("xyz")),
                    term->value());

          /* check docs */
          {
            auto docs =
              tests::Docs(*terms, term->cookie(), irs::IndexFeatures::None);
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(0, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(1, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(2, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(3, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(4, docs->Value());
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
          }
        }

        ASSERT_FALSE(term->next());
      }

      // check field
      {
        constexpr irs::field_id id = kDuplicated;  // "duplicated"
        auto field = segment.Field(id);
        ASSERT_EQ(id, field->meta().id);

        // check terms
        auto terms = segment.Field(id);
        ASSERT_NE(nullptr, terms);
        ASSERT_EQ(2, terms->size());
        ASSERT_EQ(4, terms->docs_count());
        ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("abcd")),
                  (terms->min)());
        ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("vczc")),
                  (terms->max)());

        auto term = terms->iterator();

        // check term: abcd
        {
          ASSERT_TRUE(term->next());
          ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("abcd")),
                    term->value());

          // check docs
          {
            auto docs =
              tests::Docs(*terms, term->cookie(), irs::IndexFeatures::None);
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(0, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(4, docs->Value());
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
          }
        }

        // check term: vczc
        {
          ASSERT_TRUE(term->next());
          ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("vczc")),
                    term->value());

          // check docs
          {
            auto docs =
              tests::Docs(*terms, term->cookie(), irs::IndexFeatures::None);
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(1, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(2, docs->Value());
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
          }
        }

        ASSERT_FALSE(term->next());
      }

      // check field
      {
        constexpr irs::field_id id = kPrefix;  // "prefix"
        auto field = segment.Field(id);
        ASSERT_EQ(id, field->meta().id);

        // check terms
        auto terms = segment.Field(id);
        ASSERT_NE(nullptr, terms);
        ASSERT_EQ(2, terms->size());
        ASSERT_EQ(2, terms->docs_count());
        ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("abcd")),
                  (terms->min)());
        ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("abcde")),
                  (terms->max)());

        auto term = terms->iterator();

        // check term: abcd
        {
          ASSERT_TRUE(term->next());
          ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("abcd")),
                    term->value());

          // check docs
          {
            auto docs =
              tests::Docs(*terms, term->cookie(), irs::IndexFeatures::None);
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(0, docs->Value());
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
          }
        }

        // check term: abcde
        {
          ASSERT_TRUE(term->next());
          ASSERT_EQ(irs::ViewCast<irs::byte_type>(std::string_view("abcde")),
                    term->value());

          // check docs
          {
            auto docs =
              tests::Docs(*terms, term->cookie(), irs::IndexFeatures::None);
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(3, docs->Value());
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_FALSE(!irs::doc_limits::eof(docs->Next()));
          }
        }

        ASSERT_FALSE(term->next());
      }

      // invalid field
      {
        ASSERT_EQ(nullptr, segment.Field(static_cast<irs::field_id>(999)));
      }
    }
  }
}
