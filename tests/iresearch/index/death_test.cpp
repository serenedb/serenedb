////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018 ArangoDB GmbH, Cologne, Germany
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

#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>

#include <filesystem>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <thread>
#include <utility>
#include <yaclib/algo/wait_group.hpp>

#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/index/features.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/search/filters/term.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/hook_file_system.hpp"
#include "tests/iresearch/index/index_test.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/insert_field.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

// Per-doc cs column id used by tests in this file. Holds the bytes of the
// indexed StringField named "name"; readback through `segment.Column(kNameId)`
// + `BlobPointReader` decodes back to the original string with `ReadStoredStr`.
// Also used as the field_id of the "name" StringField for removals that
// delete by name (`MakeByTerm(kNameId, "B")`), so it must equal
// `FieldIdFor("name")`.
inline constexpr irs::field_id kNameId = tests::FieldIdFor("name");
// Stable per-name field ids used by `segment.field(...)` lookups in this
// file. Tests only use these to address the term reader for a known JSON
// field name; the on-disk index keys fields by id.
inline constexpr irs::field_id kSameId = tests::FieldIdFor("same");

tests::Terms MakeByTerm(irs::field_id field_id, std::string_view value) {
  return {field_id, {std::string{value}}};
}

// Insert `doc->indexed` into `writer` and capture the indexed StringField
// named "name" into the cs column under `kNameId` at the same DocId. Tests
// then read it back with `segment.Column(kNameId)` + `BlobPointReader`.
bool InsertWithName(irs::SegmentSession& writer, const tests::Document& doc) {
  auto d = writer.Insert();
  if (!tests::InsertFields(d, doc.indexed.begin(), doc.indexed.end())) {
    return false;
  }
  const auto* name =
    dynamic_cast<const tests::StringField*>(doc.indexed.get_by_id(kNameId));
  if (name != nullptr) {
    if (auto* cs = d.Columns(); cs != nullptr) {
      tests::StoreFieldAt(*cs, kNameId, d.DocId(), *name);
    }
  }
  return true;
}

class FailingFileSystem final : public tests::HookFileSystem {
 public:
  enum class Failure : size_t {
    CREATE = 0,
    OPEN,
    REMOVE,
    SYNC,
    CLOSE,
  };

  FailingFileSystem() : FailingFileSystem{irs::Runtime::Get().Files()} {}

  explicit FailingFileSystem(duckdb::FileSystem& inner) noexcept
    : tests::HookFileSystem{inner} {}

  bool RegisterFailure(Failure type, const std::string& name) {
    return _failures.emplace(name, type).second;
  }

  size_t NumFailures() const noexcept { return _failures.size(); }

  bool NoFailures() const noexcept { return _failures.empty(); }

  void OnCreate(std::string_view name) final { Inject(Failure::CREATE, name); }
  void OnOpen(std::string_view name) final { Inject(Failure::OPEN, name); }
  void OnRemove(std::string_view name) final { Inject(Failure::REMOVE, name); }
  void OnSync(std::string_view name) final { Inject(Failure::SYNC, name); }
  void OnClose(std::string_view name) final { Inject(Failure::CLOSE, name); }

 private:
  void Inject(Failure type, std::string_view name) {
    auto it = _failures.find(std::make_pair(std::string{name}, type));

    if (_failures.end() == it) {
      return;
    }

    _failures.erase(it);
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("injected ", magic_enum::enum_name(type), " failure: ", name));
  }

  typedef std::pair<std::string, Failure> FailT;

  struct FailLess {
    bool operator()(const FailT& lhs, const FailT& rhs) const noexcept {
      if (lhs.second == rhs.second) {
        return lhs.first < rhs.first;
      }

      return lhs.second < rhs.second;
    }
  };

  std::set<FailT, FailLess> _failures;
};

class PausingFileSystem final : public tests::HookFileSystem {
 public:
  PausingFileSystem() : tests::HookFileSystem{irs::Runtime::Get().Files()} {}

  void OnSync(std::string_view) final {
    if (!std::exchange(_paused, true)) {
      syncing.Done();
      resume.Wait();
    }
  }

  yaclib::WaitGroup<> syncing{1};
  yaclib::WaitGroup<> resume{1};

 private:
  bool _paused = false;
};

class IndexDeathTest : public TestBase {
 protected:
  tests::IndexDir LocalFiles(duckdb::FileSystem& fs) {
    const auto path = test_dir() / absl::StrCat("index", ++_roots);
    std::filesystem::create_directories(path);
    return tests::IndexDir{fs, path.string()};
  }

  void OpenReader(
    std::function<void(FailingFileSystem& fs)> failure_registerer);

 private:
  size_t _roots = 0;
};

void IndexDeathTest::OpenReader(
  std::function<void(FailingFileSystem& fs)> failure_registerer) {
  constexpr irs::IndexFeatures kAllFeatures = irs::IndexFeatures::Freq |
                                              irs::IndexFeatures::Pos |
                                              irs::IndexFeatures::Offs;

  tests::JsonDocGenerator gen(TestBase::resource("simple_sequential.json"),
                              &tests::PayloadedJsonFieldFactory);
  constexpr std::string_view kNames[]{"A", "B", "C", "D", "E", "F", "G"};
  std::vector<const tests::Document*> docs;
  for (size_t i = 0; i != std::size(kNames); ++i) {
    docs.push_back(gen.next());
  }
  auto query_doc2 = MakeByTerm(kNameId, "B");

  // create source segment
  FailingFileSystem fs;
  const auto dir = LocalFiles(fs);

  // write index
  {
    auto writer = dir.Session();
    for (const auto* doc : docs) {
      ASSERT_TRUE(InsertWithName(writer, *doc));
    }
    dir.Commit(writer);

    tests::Remove(dir, query_doc2);
  }

  failure_registerer(fs);

  while (!fs.NoFailures()) {
    ASSERT_SQL_ERROR(dir.Reopen().Read().Open(), ERRCODE_IO_ERROR);
  }

  // check data
  auto reader = dir.Reopen().Read();

  ASSERT_EQ(1, reader.size());
  ASSERT_EQ(std::size(kNames), reader.Docs());
  ASSERT_EQ(std::size(kNames) - 1, reader.LiveDocs());

  // validate index
  tests::index_t expected_index;
  expected_index.emplace_back();
  for (const auto* doc : docs) {
    expected_index.back().insert(*doc);
  }
  tests::AssertIndex(reader, expected_index, kAllFeatures);

  // validate columnstore
  auto& segment = reader[0];
  const auto* column = segment.Column(kNameId);
  ASSERT_NE(nullptr, column);
  tests::BlobPointReader values{segment, *column};
  ASSERT_EQ(std::size(kNames), segment.Docs());
  ASSERT_EQ(std::size(kNames) - 1, segment.LiveDocs());
  auto terms = segment.Field(kSameId);
  ASSERT_NE(nullptr, terms);
  auto term_itr = terms->iterator();
  ASSERT_TRUE(term_itr->next());
  auto docs_itr =
    tests::Docs(*terms, term_itr->cookie(), irs::IndexFeatures::None);
  for (const auto name : kNames) {
    ASSERT_TRUE(!irs::doc_limits::eof(docs_itr->Next()));
    ASSERT_EQ(
      name, tests::ReadStoredStr<std::string_view>(values, docs_itr->Value()));
  }
  ASSERT_FALSE(!irs::doc_limits::eof(docs_itr->Next()));

  // validate live docs
  auto live_docs = segment.DocsIterator();
  for (const irs::doc_id_t doc : {0, 2, 3, 4, 5, 6}) {
    ASSERT_EQ(doc, live_docs->Next());
  }
  ASSERT_TRUE(irs::doc_limits::eof(live_docs->Next()));
}

using index_death_test_formats_15 = IndexDeathTest;

}  // namespace

TEST_F(index_death_test_formats_15, open_reader) {
  OpenReader([](FailingFileSystem& fs) {
    // postings list (documents)
    fs.RegisterFailure(FailingFileSystem::Failure::OPEN,
                       "0000000000000001.doc");
    // columnstore
    fs.RegisterFailure(FailingFileSystem::Failure::OPEN,
                       "0000000000000001.col");
    // term dictionary (.idx: term index + term data)
    fs.RegisterFailure(FailingFileSystem::Failure::OPEN,
                       "0000000000000001.idx");
    // postings list (positions)
    fs.RegisterFailure(FailingFileSystem::Failure::OPEN,
                       "0000000000000001.pos");
    // postings list (offset + payload)
    fs.RegisterFailure(FailingFileSystem::Failure::OPEN,
                       "0000000000000001.pay");
  });
}

TEST_F(index_death_test_formats_15, a_failed_sync_fails_only_its_own_commit) {
  const auto commit = [](const tests::IndexDir& dir) {
    const auto name = std::make_shared<tests::StringField>("name", "A");
    name->id = kNameId;
    tests::Document doc;
    doc.insert(name);
    auto writer = dir.Session();
    EXPECT_TRUE(InsertWithName(writer, doc));
    dir.Commit(writer);
  };
  PausingFileSystem pausing;
  FailingFileSystem failing;
  failing.RegisterFailure(FailingFileSystem::Failure::SYNC,
                          "0000000000000001.col");
  const auto paused = LocalFiles(pausing);
  const auto failed = LocalFiles(failing);
  const auto synced = LocalFiles(irs::Runtime::Get().Files());

  std::thread first{[&] { EXPECT_NO_THROW(commit(paused)); }};
  pausing.syncing.Wait();
  std::thread second{
    [&] { ASSERT_SQL_ERROR(commit(failed), ERRCODE_IO_ERROR); }};
  std::thread third{[&] { EXPECT_NO_THROW(commit(synced)); }};
  absl::SleepFor(absl::Milliseconds(200));
  pausing.resume.Done();
  first.join();
  second.join();
  third.join();

  EXPECT_TRUE(failing.NoFailures());
  EXPECT_EQ(1, paused.Read().Docs());
  EXPECT_EQ(0, failed.Read().Docs());
  EXPECT_EQ(1, synced.Read().Docs());
}

// =======================================================================
// Failure-injection coverage for the `.col` columnstore. The
// `irs::ColWriter` emits one `<segment>.col` file per segment
// (see `kColFormatExt` in
// iresearch/index/segment/reader.hpp), so
// per-segment columnstore failures register against `_N.col`.
// =======================================================================
