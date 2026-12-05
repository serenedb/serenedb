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

#include <absl/strings/str_cat.h>

#include <initializer_list>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment.hpp>
#include <iresearch/index/segment_meta.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iterator>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>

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

irs::SegmentRecord RecordOf(const tests::IndexDir& dir,
                            const irs::SegmentView& segment) {
  const auto& files = segment.Base().Files();
  return irs::ReadSegment(*dir.Directory(), files.id,
                          files.Size(irs::kSegFile));
}

irs::Segment Reopen(const tests::IndexDir& dir, duckdb::FileSystem& fs,
                    const irs::SegmentView& segment,
                    const irs::SegmentFiles& files) {
  return irs::Segment{std::make_shared<const irs::SegmentDirectory>(
                        dir.Db(), fs, dir.Root(), nullptr,
                        std::make_shared<irs::HnswBases>(), false),
                      segment.Docs(), files};
}

std::string CorruptionOf(const tests::IndexDir& dir,
                         const irs::SegmentView& segment,
                         const irs::SegmentFiles& files) {
  const auto reopened = Reopen(dir, dir.Fs(), segment, files);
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
  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};
  const auto id = irs::NextSegmentId(dir.SegmentIds());
  irs::SegmentFiles files{.id = id, .columns = id, .index = id};
  auto& tracker = dir.Tracker(irs::FileName(id));
  irs::WriteSegment(tracker, files, {}, {});
  files.kinds = irs::kSegFile;
  files.sizes[irs::KindIndex(irs::kSegFile)] =
    tracker.Files()[irs::KindIndex(irs::kSegFile)];
  const irs::Segment segment{dir.Directory(), 0, files};
  ASSERT_EQ(0, segment.Docs());
  ASSERT_TRUE(segment.Columns().Columns().empty());
  ASSERT_TRUE(segment.FieldIds().empty());
}

TEST(segment_test, writes_only_files_with_data) {
  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};
  constexpr auto kPositions =
    irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
  CommitNames(dir, {"A", "B"}, std::nullopt);
  CommitNames(dir, {"A", "B"}, irs::IndexFeatures::None);
  CommitNames(dir, {"A", "A"}, irs::IndexFeatures::None);
  CommitNames(dir, {"A", "B"}, kPositions);

  const auto reader = dir.Read();
  ASSERT_EQ(4, reader.size());
  EXPECT_EQ(irs::kColFile | irs::kSegFile, reader[0].Base().Files().kinds);
  EXPECT_EQ(irs::kColFile | irs::kIdxFile | irs::kSegFile,
            reader[1].Base().Files().kinds);
  EXPECT_EQ(irs::kColFile | irs::kDocFile | irs::kSegFile,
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
  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};
  CommitNames(dir, {"A", "B", "A"}, irs::IndexFeatures::None);
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& written = reader[0];
  ASSERT_EQ(irs::kColFile | irs::kIdxFile | irs::kDocFile | irs::kSegFile,
            written.Base().Files().kinds);

  tests::OpenedFiles fs{dir.Fs()};
  const auto segment = Reopen(dir, fs, written, written.Base().Files());
  EXPECT_EQ(3, segment.Docs());
  EXPECT_EQ(std::set<std::string>{}, fs.Take());

  ASSERT_NE(nullptr, segment.Column(kName));
  EXPECT_EQ(tests::FilesOf(written, irs::kSegFile | irs::kColFile), fs.Take());

  const auto* field = segment.Field(kName);
  ASSERT_NE(nullptr, field);
  EXPECT_EQ(2, field->size());
  EXPECT_EQ(
    tests::FilesOf(written, irs::kSegFile | irs::kIdxFile | irs::kDocFile),
    fs.Take());

  EXPECT_NE(nullptr, segment.Column(kName));
  EXPECT_NE(nullptr, segment.Field(kName));
  EXPECT_EQ(std::set<std::string>{}, fs.Take());
}

TEST(segment_test, refuses_a_part_of_an_unreadable_version) {
  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};
  {
    const tests::FakeBuild newer{2, 1, 2};
    CommitNames(dir, {"A", "B"}, irs::IndexFeatures::None);
  }
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& written = reader[0];

  const tests::FakeBuild older{1, 1, 1};
  const auto segment = Reopen(dir, dir.Fs(), written, written.Base().Files());
  try {
    segment.Column(kName);
    ADD_FAILURE() << "opened a part of a newer storage version";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, ERRCODE_FEATURE_NOT_SUPPORTED) << e.what();
    EXPECT_NE(std::string::npos,
              std::string_view{e.what()}.find(absl::StrCat(
                "the columns part of segment file '",
                *tests::FilesOf(written, irs::kSegFile).begin(),
                "' has storage version sdb_v2, and this build reads storage "
                "versions sdb_v1 through sdb_v1")))
      << e.what();
  }
}

TEST(segment_test, reads_its_segment_file_on_first_use) {
  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};
  CommitNames(dir, {"A", "B", "A"}, irs::IndexFeatures::None);
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto& written = reader[0];
  const auto& files = written.Base().Files();

  tests::OpenedFiles fs{dir.Fs()};
  const auto directory = std::make_shared<const irs::SegmentDirectory>(
    dir.Db(), fs, dir.Root(), nullptr, std::make_shared<irs::HnswBases>(),
    false);
  const irs::Segment segment{directory, written.Docs(), files};
  EXPECT_EQ(3, segment.Docs());
  EXPECT_EQ(files, segment.Files());
  EXPECT_EQ(std::set<std::string>{}, fs.Take());

  ASSERT_NE(nullptr, segment.Column(kName));
  EXPECT_EQ(tests::FilesOf(written, irs::kSegFile | irs::kColFile), fs.Take());

  const auto* field = segment.Field(kName);
  ASSERT_NE(nullptr, field);
  EXPECT_EQ(2, field->size());
  EXPECT_EQ(
    tests::FilesOf(written, irs::kSegFile | irs::kIdxFile | irs::kDocFile),
    fs.Take());

  auto missing_files = files;
  ++missing_files.id;
  const irs::Segment missing{directory, 3, missing_files};
  EXPECT_ANY_THROW(missing.Column(kName));
  EXPECT_ANY_THROW(missing.Field(kName));
  EXPECT_ANY_THROW(missing.Column(kName));

  auto other_files = files;
  ++other_files.sizes[irs::KindIndex(irs::kColFile)];
  const irs::Segment other{directory, 3, other_files};
  try {
    other.Column(kName);
    ADD_FAILURE() << "opened a segment whose .seg lists other files";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, ERRCODE_INDEX_CORRUPTED) << e.what();
    EXPECT_NE(std::string::npos,
              std::string_view{e.what()}.find(
                "does not list the files its segment records"))
      << e.what();
  }
}

TEST(segment_test, reads_files_at_recorded_sizes) {
  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};
  CommitNames(dir, {"A", "B", "A"}, irs::IndexFeatures::None);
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
  const auto record = RecordOf(dir, segment);
  EXPECT_EQ(files.kinds, record.files.kinds);
  EXPECT_EQ(files.sizes, record.files.sizes);
  EXPECT_EQ("", CorruptionOf(dir, segment, files));

  const auto col = *tests::FilesOf(segment, irs::kColFile).begin();
  auto longer = dir.ReadWhole(col);
  longer.push_back(0);
  {
    auto out = dir.Create(col);
    out->WriteData(longer.data(), longer.size());
    out->Close();
  }
  const auto size_error = CorruptionOf(dir, segment, files);
  EXPECT_NE(std::string::npos,
            size_error.find("but its segment recorded it as"))
    << size_error;

  ASSERT_SQL_ERROR(
    irs::ReadSegment(*dir.Directory(), files.id, files.Size(irs::kSegFile) + 1),
    ERRCODE_INDEX_CORRUPTED);
}

TEST(segment_test, open) {
  tests::JsonDocGenerator gen(TestBase::resource("simple_sequential.json"),
                              &tests::GenericJsonFieldFactory);
  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};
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
    const auto opened =
      Reopen(dir, dir.Fs(), reader[0], reader[0].Base().Files());
    const irs::SegmentView segment{opened, nullptr, nullptr, 0};
    ASSERT_EQ(5, segment.Docs());
    ASSERT_EQ(5, segment.LiveDocs());

    const auto* column = segment.Column(kName);
    ASSERT_NE(nullptr, column);
    irs::tests::BlobPointReader values{segment, *column};

    // read documents
    ASSERT_EQ("A", irs::tests::ReadStoredStr<std::string_view>(values, 1));
    ASSERT_EQ("B", irs::tests::ReadStoredStr<std::string_view>(values, 2));
    ASSERT_EQ("C", irs::tests::ReadStoredStr<std::string_view>(values, 3));
    ASSERT_EQ("D", irs::tests::ReadStoredStr<std::string_view>(values, 4));
    ASSERT_EQ("E", irs::tests::ReadStoredStr<std::string_view>(values, 5));

    ASSERT_TRUE(values.IsNull(6));  // read invalid document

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
      ASSERT_EQ(1, it->Next());
      ASSERT_EQ(2, it->Next());
      ASSERT_EQ(3, it->Next());
      ASSERT_EQ(4, it->Next());
      ASSERT_EQ(5, it->Next());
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
            auto docs = tests::Docs(term->postings(irs::IndexFeatures::None));
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(1, docs->Value());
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
            auto docs = tests::Docs(term->postings(irs::IndexFeatures::None));
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(2, docs->Value());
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
            auto docs = tests::Docs(term->postings(irs::IndexFeatures::None));
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(3, docs->Value());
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
            auto docs = tests::Docs(term->postings(irs::IndexFeatures::None));
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(4, docs->Value());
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
            auto docs = tests::Docs(term->postings(irs::IndexFeatures::None));
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(5, docs->Value());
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
            auto docs = tests::Docs(term->postings(irs::IndexFeatures::None));
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(1, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(2, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(3, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(4, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(5, docs->Value());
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
            auto docs = tests::Docs(term->postings(irs::IndexFeatures::None));
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(1, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(5, docs->Value());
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
            auto docs = tests::Docs(term->postings(irs::IndexFeatures::None));
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(2, docs->Value());
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(3, docs->Value());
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
            auto docs = tests::Docs(term->postings(irs::IndexFeatures::None));
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(1, docs->Value());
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
            auto docs = tests::Docs(term->postings(irs::IndexFeatures::None));
            ASSERT_TRUE(!irs::doc_limits::eof(docs->Next()));
            ASSERT_EQ(4, docs->Value());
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
