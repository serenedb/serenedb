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

#include "index_tests.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/flat_hash_set.h>
#include <absl/random/random.h>
#include <faiss/utils/distances.h>

#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/norm.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <iresearch/utils/regexp_acceptor.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <iresearch/utils/wildcard_utils.hpp>
#include <roaring/roaring.hh>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include "formats/column/test_cs_helpers.hpp"
#include "index_dir.hpp"
#include "insert_field.hpp"
#include "mock_tokenizer.hpp"
#include "test_resources.hpp"
#include "tests_shared.hpp"

using namespace std::literals;

namespace {

// Per-doc cs column id used by tests in this file. `kNameColumnId` keys the
// column that holds the document's "name" StringField -- it backs the
// `segment.Column(kNameColumnId)` read-back paths the tests use to validate
// per-doc bytes after insertion.
inline constexpr irs::field_id kNameColumnId = 1;
inline constexpr irs::field_id kNameUpper = 2;

inline void CaptureNameLikeFields(irs::SegmentWriter::Batch& d,
                                  const tests::Particle& indexed) {
  if (const auto* name =
        dynamic_cast<const tests::StringField*>(indexed.get("name"))) {
    if (auto* cs = d.Columns(); cs != nullptr) {
      irs::tests::StoreFieldAt(*cs, kNameColumnId, d.DocId(), *name);
    }
  }
  if (const auto* name_upper =
        dynamic_cast<const tests::StringField*>(indexed.get("NAME"))) {
    if (auto* cs = d.Columns(); cs != nullptr) {
      irs::tests::StoreFieldAt(*cs, kNameUpper, d.DocId(), *name_upper);
    }
  }
}

// Probe each field's `Write` to surface serializer failures, mirroring
// the legacy STORE pass that batched serialization next to indexing.
// The bytes are discarded; only the return value matters.
inline bool ProbeWritable(const tests::Particle& indexed) {
  irs::bstring scratch;
  irs::tests::BstringDataOutput out{scratch};
  for (auto it = indexed.begin(); it != indexed.end(); ++it) {
    scratch.clear();
    if (!it->Write(out)) {
      return false;
    }
  }
  return true;
}

// Insert one doc into `writer` and capture per-doc "name"/"NAME"
// StringField bytes into the cs columns keyed by `kNameColumnId`/`kNameUpper`.
inline bool InsertWithName(irs::SegmentSession& writer,
                           const tests::Document& src) {
  if (!ProbeWritable(src.indexed)) {
    return false;
  }
  auto d = writer.Insert();
  if (!tests::InsertFields(d, src.indexed.begin(), src.indexed.end())) {
    return false;
  }
  CaptureNameLikeFields(d, src.indexed);
  return true;
}

// Stable per-name field ids, sourced from the canonical
// `tests::FieldIdFor` mapping in doc_generator.hpp. Tests still spell the
// name as a `kXxxFieldId` constant for readability; the value comes from a
// single, project-wide table so shared factories and per-test factories
// land on the same id (otherwise indexed fields collide on
// `field_limits::invalid()` and `segment.Field(id)` returns nullptr).
inline constexpr irs::field_id kNameFieldId = tests::FieldIdFor("name");
inline constexpr irs::field_id kName1FieldId = tests::FieldIdFor("name1");
inline constexpr irs::field_id kSameFieldId = tests::FieldIdFor("same");
inline constexpr irs::field_id kDuplicatedFieldId =
  tests::FieldIdFor("duplicated");
inline constexpr irs::field_id kValueFieldId = tests::FieldIdFor("value");
inline constexpr irs::field_id kTestFieldId = tests::FieldIdFor("test");
inline constexpr irs::field_id kNameAnlPayFieldId =
  tests::FieldIdFor("name_anl_pay");

using tests::FieldIdFor;

tests::Terms MakeByTerms(irs::field_id field_id,
                         std::initializer_list<std::string_view> values) {
  return {field_id, {values.begin(), values.end()}};
}

}  // namespace
namespace tests {

struct IncompatibleAttribute : irs::Attribute {};

REGISTER_ATTRIBUTE(IncompatibleAttribute);

std::string IndexTestBase::to_string(
  const testing::TestParamInfo<index_test_context>& info) {
  return std::string{std::get<0>(info.param).name};
}

duckdb::FileSystem& DatabaseFileSystem() {
  return duckdb::FileSystem::GetFileSystem(
    irs::DuckDBEngine::Instance().instance());
}

std::shared_ptr<IndexDir> IndexTestBase::get_directory(
  const TestBase& ctx) const {
  return std::get<0>(GetParam()).factory(&ctx);
}

irs::doc_id_t IndexTestBase::GetPostingsBlockSize() const {
  return irs::doc_limits::kBlockSize;
}

void IndexTestBase::write_segment(irs::SegmentSession& writer,
                                  tests::IndexSegment& segment,
                                  tests::DocGeneratorBase& gen,
                                  const StoreHook& store) {
  const Document* src;
  while ((src = gen.next())) {
    segment.insert(*src);

    auto doc = writer.Insert();
    ASSERT_TRUE(
      tests::InsertFields(doc, src->indexed.begin(), src->indexed.end()));
    if (store) {
      store(doc, *src);
    } else {
      CaptureNameLikeFields(doc, src->indexed);
    }
  }
}

void IndexTestBase::add_segment(irs::SegmentSession& writer,
                                tests::DocGeneratorBase& gen,
                                const StoreHook& store) {
  _index.emplace_back();
  write_segment(writer, _index.back(), gen, store);
  dir().Commit(writer);
}

void IndexTestBase::add_segments(irs::SegmentSession& writer,
                                 std::vector<DocGeneratorBase::ptr>& gens) {
  for (auto& gen : gens) {
    _index.emplace_back();
    write_segment(writer, _index.back(), *gen);
  }
  dir().Commit(writer);
}

void IndexTestBase::add_segment(tests::DocGeneratorBase& gen, OpenMode mode,
                                const IndexOptions& opts,
                                const StoreHook& store) {
  auto writer = open_writer(mode, opts);
  add_segment(writer, gen, store);
}

void IndexTestBase::add_segment_batched(tests::DocGeneratorBase& gen,
                                        size_t batch_size, OpenMode mode,
                                        const IndexOptions& opts) {
  if (!(mode & kOmAppend)) {
    dir().Clear();
  }
  _index.emplace_back();
  ASSERT_TRUE(InsertBatch(dir(), opts, gen, _index.back(), batch_size));
}

}  // namespace tests

// `TermReader::term` and `ReadDocs` were whole-field conveniences; a
// reader answers per term now, so these do the seek the caller used to be
// spared.
irs::PostingMeta PostingMetaOf(const irs::TermReader& field,
                               irs::bytes_view term) {
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  auto it = field.iterator(arena);
  return it && it->seek(term) ? it->cookie() : irs::PostingMeta{};
}

class IndexTestCase : public tests::IndexTestBase {
 public:
  void assert_index(size_t skip = 0,
                    const irs::RegexpAcceptor* acceptor = nullptr) const {
    IndexTestBase::assert_index(irs::IndexFeatures::Freq, skip, acceptor);
    IndexTestBase::assert_index(
      irs::IndexFeatures::Freq | irs::IndexFeatures::Pos, skip, acceptor);
    IndexTestBase::assert_index(irs::IndexFeatures::Freq |
                                  irs::IndexFeatures::Pos |
                                  irs::IndexFeatures::Offs,
                                skip, acceptor);
  }

  void ConcurrentReadIndex() {
    // write test docs
    {
      tests::JsonDocGenerator gen(
        resource("simple_single_column_multi_term.json"),
        &tests::PayloadedJsonFieldFactory);
      add_segment(gen);
    }

    auto& expected_index = index();
    auto actual_reader = dir().Read();
    ASSERT_EQ(1, actual_reader.size());
    ASSERT_EQ(expected_index.size(), actual_reader.size());

    size_t thread_count = 16;                         // arbitrary value > 1
    std::vector<const tests::Field*> expected_terms;  // used to validate terms
                                                      // used to validate docs
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    std::vector<irs::SeekTermIterator::ptr> expected_term_itrs;

    auto& actual_segment = actual_reader[0];
    auto actual_terms = actual_segment.Field(kNameAnlPayFieldId);
    ASSERT_FALSE(!actual_terms);

    for (size_t i = 0; i < thread_count; ++i) {
      auto field = expected_index[0].fields().find(kNameAnlPayFieldId);
      ASSERT_NE(expected_index[0].fields().end(), field);
      expected_terms.emplace_back(&field->second);
      ASSERT_TRUE(nullptr != expected_terms.back());
      expected_term_itrs.emplace_back(expected_terms.back()->iterator(arena));
      ASSERT_FALSE(!expected_term_itrs.back());
    }

    std::mutex mutex;

    // validate terms async
    {
      std::vector<std::jthread> threads;

      {
        std::lock_guard lock(mutex);

        for (size_t i = 0; i < thread_count; ++i) {
          auto& act_terms = actual_terms;
          auto& exp_terms = expected_terms[i];

          threads.emplace_back([&mutex, &act_terms, &exp_terms]() -> void {
            {
              // wait for all threads to be registered
              std::lock_guard lock(mutex);
            }

            irs::LocalBudget arena_budget{TestAccount()};
            irs::ArenaAllocator arena{arena_budget};
            auto act_term_itr = act_terms->iterator(arena);
            auto exp_terms_itr = exp_terms->iterator(arena);
            ASSERT_FALSE(!act_term_itr);
            ASSERT_FALSE(!exp_terms_itr);

            while (act_term_itr->next()) {
              ASSERT_TRUE(exp_terms_itr->next());
              ASSERT_EQ(exp_terms_itr->value(), act_term_itr->value());
            }

            ASSERT_FALSE(exp_terms_itr->next());
          });
        }
      }

      threads.clear();
    }

    // validate docs async
    {
      auto actual_term_itr = actual_terms->iterator(arena);

      while (actual_term_itr->next()) {
        for (size_t i = 0; i < thread_count; ++i) {
          ASSERT_TRUE(expected_term_itrs[i]->next());
          ASSERT_EQ(expected_term_itrs[i]->value(), actual_term_itr->value());
        }

        std::vector<std::jthread> threads;

        {
          std::lock_guard lock(mutex);

          for (size_t i = 0; i < thread_count; ++i) {
            auto& act_term_itr = actual_term_itr;
            auto& exp_term_itr = expected_term_itrs[i];

            threads.emplace_back(
              [&mutex, &actual_terms, &act_term_itr, &exp_term_itr]() -> void {
                constexpr irs::IndexFeatures kFeatures =
                  irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                  irs::IndexFeatures::Offs;
                irs::LocalBudget thread_budget{TestAccount()};
                irs::ArenaAllocator thread_arena{thread_budget};
                irs::SeekTermIterator::ptr own_term_itr;
                std::unique_ptr<tests::PostingsCursor> act_docs_itr;
                std::unique_ptr<tests::PostingsCursor> exp_docs_itr;

                {
                  // wait for all threads to be registered
                  std::lock_guard lock(mutex);

                  // iterators are not thread-safe
                  own_term_itr = actual_terms->iterator(thread_arena);
                  ASSERT_TRUE(own_term_itr->seek(act_term_itr->value()));
                  act_docs_itr =
                    tests::Docs(own_term_itr->postings(kFeatures), kFeatures);
                  exp_docs_itr =
                    tests::Docs(exp_term_itr->postings(kFeatures), kFeatures);
                }

                auto* actual_pos = act_docs_itr->Positions();
                auto* expected_pos = exp_docs_itr->Positions();
                ASSERT_FALSE(!actual_pos);
                ASSERT_FALSE(!expected_pos);

                while (!irs::doc_limits::eof(act_docs_itr->Next())) {
                  ASSERT_TRUE(!irs::doc_limits::eof(exp_docs_itr->Next()));
                  ASSERT_EQ(exp_docs_itr->Value(), act_docs_itr->Value());
                  ASSERT_EQ(exp_docs_itr->GetFreq(), act_docs_itr->GetFreq());

                  auto* expected_offs = irs::get<irs::OffsAttr>(*expected_pos);
                  auto* actual_offs = irs::get<irs::OffsAttr>(*actual_pos);
                  ASSERT_FALSE(!expected_offs);
                  ASSERT_FALSE(!actual_offs);

                  auto* expected_pay = irs::get<irs::PayAttr>(*expected_pos);
                  auto* actual_pay = irs::get<irs::PayAttr>(*actual_pos);
                  if (expected_pay) {
                    ASSERT_FALSE(!actual_pay);
                  }

                  while (actual_pos->next()) {
                    ASSERT_TRUE(expected_pos->next());
                    ASSERT_EQ(expected_pos->value(), actual_pos->value());
                    ASSERT_EQ(expected_offs->start, actual_offs->start);
                    ASSERT_EQ(expected_offs->end, actual_offs->end);
                    if (expected_pay) {
                      ASSERT_EQ(expected_pay->value, actual_pay->value);
                    }
                  }

                  ASSERT_FALSE(expected_pos->next());
                }

                ASSERT_FALSE(!irs::doc_limits::eof(exp_docs_itr->Next()));
              });
          }
        }

        threads.clear();
      }

      for (size_t i = 0; i < thread_count; ++i) {
        ASSERT_FALSE(expected_term_itrs[i]->next());
      }
    }
  }

  void WriterBatchWithErrorRollback() {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);

    // Requesting features beyond a field's first-seen set is rejected by the
    // slot acquisition and poisons the batch.
    struct FieldT {
      irs::IndexFeatures features;
      mutable irs::KeywordTokenizer token_stream{TestAccount()};

      irs::field_id Id() const { return 424242; }
      irs::IndexFeatures GetIndexFeatures() const { return features; }
      irs::analysis::Tokenizer& GetTokens() const { return token_stream; }
      std::string_view Value() const { return "test_field"; }
    };
    FieldT valid_field{irs::IndexFeatures::Freq};
    FieldT invalid_field{irs::IndexFeatures::Freq | irs::IndexFeatures::Pos};

    const tests::Document* doc1 = gen.next();
    const tests::Document* doc2 = gen.next();
    const tests::Document* doc3 = gen.next();
    auto writer = open_writer(tests::kOmCreate);
    {
      auto doc = writer.Insert(3);
      doc.NextFieldBatch();
      const auto first = doc.DocId();

      ASSERT_TRUE(tests::InsertFields(doc, first, doc1->stored.begin(),
                                      doc1->stored.end()));
      ASSERT_TRUE(tests::InsertFields(doc, first + 1, doc2->stored.begin(),
                                      doc2->stored.end()));

      ASSERT_TRUE(tests::InsertField(doc, first + 2, valid_field));
      ASSERT_FALSE(tests::InsertField(doc, first + 2, invalid_field));

      ASSERT_FALSE(doc);
      ASSERT_EQ("the field was created with other index features", doc.Error());
      // entire batch should be rollbacked
    }
    ASSERT_TRUE(InsertWithName(writer, *doc3));
    dir().Commit(writer);
    // should be only one live doc - doc3
    auto reader = dir().Read();
    ASSERT_EQ(1, reader.size());
    auto& segment = reader[0];  // assume 0 is id of first/only segment
    ASSERT_EQ(1, segment.LiveDocs());
    auto* column = segment.Column(kNameColumnId);
    ASSERT_NE(nullptr, column);
    irs::tests::BlobPointReader values{segment, *column};
    auto terms = segment.Field(kSameFieldId);
    ASSERT_NE(nullptr, terms);
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    auto term_itr = terms->iterator(arena);
    ASSERT_TRUE(term_itr->next());
    // skip docs deleted during batch rollback
    auto docs_itr = tests::MaskPostings(
      segment, term_itr->postings(irs::IndexFeatures::None));
    ASSERT_TRUE(!irs::doc_limits::eof(docs_itr->Next()));
    ASSERT_EQ("C", irs::tests::ReadStoredStr<std::string_view>(
                     values, docs_itr->Value()));  // 'name' value in doc3
    ASSERT_FALSE(!irs::doc_limits::eof(docs_itr->Next()));
  }

  void ConcurrentReadSingleColumnSmoke() {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    std::vector<const tests::Document*> expected_docs;

    // write some data into columnstore
    auto writer = open_writer(tests::kOmCreate);
    for (auto* doc = gen.next(); doc; doc = gen.next()) {
      ASSERT_TRUE(InsertWithName(writer, *doc));
      expected_docs.push_back(doc);
    }
    dir().Commit(writer);

    auto reader = open_reader();

    // 1-st iteration: noncached
    // 2-nd iteration: cached
    for (size_t i = 0; i < 2; ++i) {
      auto read_columns = [&expected_docs, &reader] {
        irs::LocalBudget budget{TestAccount()};
        size_t i = 0;
        for (auto& segment : reader) {
          auto* column = segment.Column(kNameColumnId);
          if (!column) {
            return false;
          }
          irs::tests::BlobPointReader values{segment, *column,
                                             irs::TrackedAllocator<>{budget}};
          for (irs::doc_id_t doc = (irs::doc_limits::min)(),
                             max = segment.Docs();
               doc <= max; ++doc) {
            auto* expected_doc = expected_docs[i];
            auto expected_name =
              expected_doc->stored.get<tests::StringField>("name")->value();
            if (expected_name !=
                irs::tests::ReadStoredStr<std::string_view>(values, doc)) {
              return false;
            }

            ++i;
          }
        }

        return true;
      };

      std::mutex mutex;
      bool ready = false;
      std::condition_variable ready_cv;

      auto wait_for_all = [&mutex, &ready, &ready_cv] {
        // wait for all threads to be registered
        std::unique_lock lock(mutex);
        while (!ready) {
          ready_cv.wait(lock);
        }
      };

      const auto thread_count = 10;
      std::vector<int> results(thread_count, 0);
      std::vector<std::thread> pool;

      for (size_t i = 0; i < thread_count; ++i) {
        auto& result = results[i];
        pool.emplace_back(std::thread([&wait_for_all, &result, &read_columns] {
          wait_for_all();
          result = static_cast<int>(read_columns());
        }));
      }

      // all threads registered... go, go, go...
      {
        std::lock_guard lock{mutex};
        ready = true;
        ready_cv.notify_all();
      }

      for (auto& thread : pool) {
        thread.join();
      }

      ASSERT_TRUE(std::all_of(results.begin(), results.end(),
                              [](int res) { return 1 == res; }));
    }
  }

  void InsertDocWithNullEmptyTerm() {
    class Field {
     public:
      Field(irs::field_id id, const std::string_view& value)
        : _stream(irs::MakeTrackedObject<irs::KeywordTokenizer>(TestAccount())),
          _id(id),
          _value(value) {}
      Field(Field&& other) noexcept
        : _stream(std::move(other._stream)),
          _id(other._id),
          _value(std::move(other._value)) {}
      irs::field_id Id() const { return _id; }
      irs::analysis::Tokenizer& GetTokens() const { return *_stream; }
      std::string_view Value() const { return _value; }
      irs::IndexFeatures GetIndexFeatures() const {
        return irs::IndexFeatures::None;
      }

     private:
      mutable irs::TrackedUniquePtr<irs::KeywordTokenizer> _stream;
      irs::field_id _id;
      std::string_view _value;
    };

    // write docs with empty terms
    {
      auto writer = open_writer(tests::kOmCreate);
      // doc0: empty, nullptr
      {
        std::vector<Field> doc;
        doc.emplace_back(kNameFieldId, std::string_view("", 0));
        doc.emplace_back(kNameFieldId, std::string_view{});
        ASSERT_TRUE(tests::Insert(writer, doc.begin(), doc.end()));
      }
      // doc1: nullptr, empty, nullptr
      {
        std::vector<Field> doc;
        doc.emplace_back(kName1FieldId, std::string_view{});
        doc.emplace_back(kName1FieldId, std::string_view("", 0));
        doc.emplace_back(kNameFieldId, std::string_view{});
        ASSERT_TRUE(tests::Insert(writer, doc.begin(), doc.end()));
      }
      dir().Commit(writer);
    }

    // check fields with empty terms
    {
      auto reader = dir().Read();
      ASSERT_EQ(1, reader.size());
      auto& segment = reader[0];

      {
        const auto ids = segment.FieldIds();
        ASSERT_EQ(2u, ids.size());
      }

      {
        auto* field = segment.Field(kNameFieldId);
        ASSERT_NE(nullptr, field);
        ASSERT_EQ(1, field->size());
        ASSERT_EQ(2, field->docs_count());
        irs::LocalBudget arena_budget{TestAccount()};
        irs::ArenaAllocator arena{arena_budget};
        auto term = field->iterator(arena);
        ASSERT_TRUE(term->next());
        ASSERT_EQ(0, term->value().size());
        ASSERT_FALSE(term->next());
      }

      {
        auto* field = segment.Field(kName1FieldId);
        ASSERT_NE(nullptr, field);
        ASSERT_EQ(1, field->size());
        ASSERT_EQ(1, field->docs_count());
        irs::LocalBudget arena_budget{TestAccount()};
        irs::ArenaAllocator arena{arena_budget};
        auto term = field->iterator(arena);
        ASSERT_TRUE(term->next());
        ASSERT_EQ(0, term->value().size());
        ASSERT_FALSE(term->next());
      }
    }
  }
};

TEST_P(IndexTestCase, s2sequence) {
  std::vector<std::string> sequence;
  absl::flat_hash_set<std::string> indexed;

  {
    auto writer = open_writer(tests::kOmCreate);
    std::ifstream stream{resource("s2sequence"), std::ifstream::in};
    ASSERT_TRUE(static_cast<bool>(stream));

    std::string str;
    auto field = std::make_shared<tests::StringField>("value");
    field->id = kValueFieldId;
    tests::Document doc;
    doc.indexed.push_back(field);

    auto& expected_segment = this->index().emplace_back();
    while (std::getline(stream, str)) {
      if (str.starts_with("#")) {
        break;
      }

      field->value(str);
      indexed.emplace(std::move(str));
      ASSERT_TRUE(tests::Insert(writer, doc));
      expected_segment.insert(doc);
    }

    while (std::getline(stream, str)) {
      sequence.emplace_back(std::move(str));
    }

    dir().Commit(writer);
  }

  assert_index();

  auto reader = open_reader();
  ASSERT_EQ(1, reader.size());
  auto& segment = (reader)[0];
  auto* field = segment.Field(kValueFieldId);
  ASSERT_NE(nullptr, field);
  auto& expected_field = index().front().fields().at(kValueFieldId);
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};

  {
    auto terms = field->iterator(arena);
    ASSERT_NE(nullptr, terms);
    // The counts come from the term the iterator stands on.

    auto expected_term = expected_field.iterator(arena);
    ASSERT_NE(nullptr, expected_term);

    for (std::string_view term : sequence) {
      SCOPED_TRACE(testing::Message("Term: ") << term);

      const auto res = terms->seek(irs::ViewCast<irs::byte_type>(term));
      const auto exp_res =
        expected_term->seek(irs::ViewCast<irs::byte_type>(term));
      ASSERT_EQ(exp_res, res);

      if (res) {
        ASSERT_EQ(expected_term->value(), terms->value());
        ASSERT_EQ(terms->cookie().docs_count, 1);
      }
    }
  }

  {
    auto terms = field->iterator(arena);
    ASSERT_NE(nullptr, terms);
    // The counts come from the term the iterator stands on.

    auto expected_term = expected_field.iterator(arena);
    ASSERT_NE(nullptr, expected_term);

    for (std::string_view term : sequence) {
      SCOPED_TRACE(testing::Message("Term: ") << term);

      const auto res = terms->seek(irs::ViewCast<irs::byte_type>(term));
      const auto exp_res =
        expected_term->seek(irs::ViewCast<irs::byte_type>(term));
      ASSERT_EQ(exp_res, res);

      if (res) {
        ASSERT_EQ(expected_term->value(), terms->value());
        ASSERT_EQ(terms->cookie().docs_count, 1);
      }
    }
  }

  {
    auto terms = field->iterator(arena);
    ASSERT_NE(nullptr, terms);
    // The counts come from the term the iterator stands on.

    auto expected_term = expected_field.iterator(arena);
    ASSERT_NE(nullptr, expected_term);

    for (std::string_view term : sequence) {
      SCOPED_TRACE(testing::Message("Term: ") << term);

      const auto res = terms->seek_ge(irs::ViewCast<irs::byte_type>(term));
      const auto exp_res =
        expected_term->seek_ge(irs::ViewCast<irs::byte_type>(term));
      ASSERT_EQ(exp_res, res);

      if (res != irs::SeekResult::End) {
        ASSERT_EQ(expected_term->value(), terms->value());
        ASSERT_EQ(terms->cookie().docs_count, 1);
      }
    }
  }
}

TEST_P(IndexTestCase, serene_demo_docs) {
  {
    tests::JsonDocGenerator gen(resource("serene_demo.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  assert_index();
}

TEST_P(IndexTestCase, check_attributes_order) {
  // The legacy test exercised `segment.columns()` -- a name-ordered
  // iterator over columnstore attributes. The new typed columnstore
  // (`irs::SegmentColumns`) addresses columns by `field_id`, not
  // name, and exposes no equivalent ordered iterator. The original
  // assertion (alphabetical iteration / `seek(name)`) has no analogue
  // in the new API.
  GTEST_SKIP() << "segment.columns() name-ordered iterator removed with "
                  "the new columnstore (columns are addressed by field_id)";
}

TEST_P(IndexTestCase, writer_bulk_insert) {
  // The legacy test relied on `doc.Insert<irs::Action::INDEX|STORE>(field)`
  // and the "drop the doc when its serializer Write() returns false"
  // semantics of the inline STORE path. Action templating is gone --
  // `Document::Insert` is inverted-indexing-only -- and STORE is now
  // handled out-of-band via `Document::GetColWriter()` + `StoreFieldAt`,
  // which has no drop-on-failure hook. The exact mixed-INDEX/STORE
  // validity matrix the test asserts no longer maps to a single API call.
  GTEST_SKIP() << "Legacy Insert<Action::INDEX|STORE> drop-on-fail "
                  "semantics removed; STORE is decoupled from the doc "
                  "insert path in the new typed columnstore";
}

TEST_P(IndexTestCase, writer_batch_rollback) { WriterBatchWithErrorRollback(); }

TEST_P(IndexTestCase, insert_null_empty_term) { InsertDocWithNullEmptyTerm(); }

TEST_P(IndexTestCase, europarl_docs) {
  {
    tests::EuroparlDocTemplate doc;
    tests::DelimDocGenerator gen(resource("europarl.subset.txt"), doc);
    add_segment(gen);
  }
  assert_index();
}

TEST_P(IndexTestCase, europarl_docs_batched) {
  {
    tests::EuroparlDocTemplate doc;
    tests::DelimDocGenerator gen(resource("europarl.subset.txt"), doc);
    add_segment_batched(gen, 100, tests::kOmCreate, tests::IndexOptions{});
  }
  assert_index();
}

// The whole index read through an acceptor-driven term iterator: terms, doc
// lists, frequencies, positions and offsets, against an independently filtered
// expected index. A walk that prunes a sub-block it should have kept shows up
// as a missing term; one that mis-reads a record shows up in the postings.
TEST_P(IndexTestCase, europarl_docs_automaton) {
  {
    tests::EuroparlDocTemplate doc;
    tests::DelimDocGenerator gen(resource("europarl.subset.txt"), doc);
    add_segment(gen);
  }

  constexpr std::string_view kPatterns[]{
    "forb%",   // prefix
    "%ende%",  // part
    "%ione",   // suffix
  };

  for (const auto pattern : kPatterns) {
    SCOPED_TRACE(testing::Message("Pattern: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{TestAccount(),
                                       irs::RegexpAcceptor::WildcardTag{},
                                       irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    assert_index(0, &acceptor);
  }
}

TEST_P(IndexTestCase, europarl_docs_big) {
  if (dir().Kind() == tests::StorageKind::Local &&
      !std::getenv("SDB_LONG_TESTS")) {
    GTEST_SKIP() << "too long for a PR run: test.py --long-tests runs it";
  }
  {
    tests::EuroparlDocTemplate doc;
    tests::DelimDocGenerator gen(resource("europarl.subset.big.txt"), doc);
    add_segment(gen);
  }
  assert_index();
}

TEST_P(IndexTestCase, europarl_docs_big_automaton) {
  if (!std::getenv("SDB_LONG_TESTS")) {
    GTEST_SKIP() << "too long for a PR run: test.py --long-tests runs it";
  }

  {
    tests::EuroparlDocTemplate doc;
    tests::DelimDocGenerator gen(resource("europarl.subset.txt"), doc);
    add_segment(gen);
  }

  constexpr std::string_view kPatterns[]{
    "forb%",   // prefix
    "%ende%",  // part
    "%ione",   // suffix
  };

  for (const auto pattern : kPatterns) {
    SCOPED_TRACE(testing::Message("Pattern: '") << pattern << "'");
    const irs::RegexpAcceptor acceptor{TestAccount(),
                                       irs::RegexpAcceptor::WildcardTag{},
                                       irs::ViewCast<irs::byte_type>(pattern)};
    ASSERT_TRUE(acceptor.ok());
    assert_index(0, &acceptor);
  }
}

TEST_P(IndexTestCase, monarch_eco_onthology) {
  {
    tests::JsonDocGenerator gen(resource("ECO_Monarch.json"),
                                &tests::PayloadedJsonFieldFactory);
    add_segment(gen);
  }
  assert_index();
}

TEST_P(IndexTestCase, concurrent_read_column_mt) {
  ConcurrentReadSingleColumnSmoke();
}

TEST_P(IndexTestCase, concurrent_read_index_mt) { ConcurrentReadIndex(); }

TEST_P(IndexTestCase, get_term) {
  {
    tests::JsonDocGenerator gen(
      resource("simple_sequential.json"),
      [](tests::Document& doc, const std::string& name,
         const tests::JsonDocGenerator::JsonValue& data) {
        if (data.is_string()) {
          {
            auto f = std::make_shared<tests::StringField>(name, data.str);
            f->id = tests::FieldIdFor(name);
            doc.insert(std::move(f));
          }
        }
      });

    add_segment(gen);
  }

  auto reader = open_reader();
  ASSERT_EQ(1, reader.size());
  auto& segment = (reader)[0];
  auto* field = segment.Field(kNameFieldId);
  ASSERT_NE(nullptr, field);

  {
    const auto meta =
      PostingMetaOf(*field, irs::ViewCast<irs::byte_type>("invalid"sv));
    ASSERT_EQ(0, meta.docs_count);
    ASSERT_EQ(0, meta.freq);
  }

  {
    const auto meta =
      PostingMetaOf(*field, irs::ViewCast<irs::byte_type>("A"sv));
    ASSERT_EQ(1, meta.docs_count);
    ASSERT_EQ(1, meta.freq);
  }
}

TEST_P(IndexTestCase, ReadDocs) {
  {
    tests::JsonDocGenerator gen(
      resource("simple_sequential.json"),
      [](tests::Document& doc, const std::string& name,
         const tests::JsonDocGenerator::JsonValue& data) {
        if (data.is_string()) {
          {
            auto f = std::make_shared<tests::StringField>(name, data.str);
            f->id = tests::FieldIdFor(name);
            doc.insert(std::move(f));
          }
        }
      });

    add_segment(gen);
  }

  auto reader = open_reader();
  ASSERT_EQ(1, reader.size());
  auto& segment = (reader)[0];

  // no term
  {
    std::array<irs::doc_id_t, 10> docs{};
    auto begin = docs.begin();
    auto end = docs.end();
    auto* field = segment.Field(kNameFieldId);
    ASSERT_NE(nullptr, field);
    const auto term = irs::ViewCast<irs::byte_type>("invalid"sv);
    auto acceptor = [&](irs::doc_id_t doc) {
      *begin++ = doc;
      return begin != end;
    };
    field->ReadDocs(term, acceptor, TestAccount());
    const auto size = std::distance(docs.begin(), begin);
    ASSERT_EQ(0, size);
    ASSERT_TRUE(
      std::all_of(docs.begin(), docs.end(), [](auto v) { return v == 0; }));
  }

  // singleton term
  {
    std::array<irs::doc_id_t, 10> docs{};
    auto begin = docs.begin();
    auto end = docs.end();
    auto* field = segment.Field(kNameFieldId);
    ASSERT_NE(nullptr, field);
    const auto term = irs::ViewCast<irs::byte_type>("A"sv);
    auto acceptor = [&](irs::doc_id_t doc) {
      *begin++ = doc;
      return begin != end;
    };
    field->ReadDocs(term, acceptor, TestAccount());
    const auto size = std::distance(docs.begin(), begin);
    ASSERT_EQ(1, size);
    ASSERT_EQ(1, docs.front());
    ASSERT_TRUE(std::all_of(std::next(docs.begin(), size), docs.end(),
                            [](auto v) { return v == 0; }));
  }

  // singleton term declined by acceptor
  {
    size_t calls = 0;
    auto* field = segment.Field(kNameFieldId);
    ASSERT_NE(nullptr, field);
    const auto term = irs::ViewCast<irs::byte_type>("A"sv);
    auto acceptor = [&](irs::doc_id_t doc) {
      calls++;
      return false;
    };
    field->ReadDocs(term, acceptor, TestAccount());
    ASSERT_EQ(1, calls);
  }

  // singleton term
  {
    std::array<irs::doc_id_t, 10> docs{};
    auto begin = docs.begin();
    auto end = docs.end();
    auto* field = segment.Field(kNameFieldId);
    ASSERT_NE(nullptr, field);
    const auto term = irs::ViewCast<irs::byte_type>("C"sv);
    auto acceptor = [&](irs::doc_id_t doc) {
      *begin++ = doc;
      return begin != end;
    };
    field->ReadDocs(term, acceptor, TestAccount());
    const auto size = std::distance(docs.begin(), begin);
    ASSERT_EQ(1, size);
    ASSERT_EQ(3, docs.front());
    ASSERT_TRUE(std::all_of(std::next(docs.begin(), size), docs.end(),
                            [](auto v) { return v == 0; }));
  }

  // regular term
  {
    std::array<irs::doc_id_t, 10> docs{};
    auto begin = docs.begin();
    auto end = docs.end();
    auto* field = segment.Field(kDuplicatedFieldId);
    ASSERT_NE(nullptr, field);
    const auto term = irs::ViewCast<irs::byte_type>("abcd"sv);
    auto acceptor = [&](irs::doc_id_t doc) {
      *begin++ = doc;
      return begin != end;
    };
    field->ReadDocs(term, acceptor, TestAccount());
    const auto size = std::distance(docs.begin(), begin);
    ASSERT_EQ(6, size);
    ASSERT_EQ(1, docs[0]);
    ASSERT_EQ(5, docs[1]);
    ASSERT_EQ(11, docs[2]);
    ASSERT_EQ(21, docs[3]);
    ASSERT_EQ(27, docs[4]);
    ASSERT_EQ(31, docs[5]);
    ASSERT_TRUE(std::all_of(std::next(docs.begin(), size), docs.end(),
                            [](auto v) { return v == 0; }));
  }

  // regular term, less requested
  {
    std::array<irs::doc_id_t, 3> docs{};
    auto begin = docs.begin();
    auto end = docs.end();
    auto* field = segment.Field(kDuplicatedFieldId);
    ASSERT_NE(nullptr, field);
    const auto term = irs::ViewCast<irs::byte_type>("abcd"sv);
    auto acceptor = [&](irs::doc_id_t doc) {
      *begin++ = doc;
      return begin != end;
    };
    field->ReadDocs(term, acceptor, TestAccount());
    const auto size = std::distance(docs.begin(), begin);
    ASSERT_EQ(3, size);
    ASSERT_EQ(1, docs[0]);
    ASSERT_EQ(5, docs[1]);
    ASSERT_EQ(11, docs[2]);
  }

  // regular term, nothing requested
  {
    size_t calls = 0;
    auto* field = segment.Field(kDuplicatedFieldId);
    ASSERT_NE(nullptr, field);
    const auto term = irs::ViewCast<irs::byte_type>("abcd"sv);
    auto acceptor = [&](irs::doc_id_t doc) {
      calls++;
      return false;
    };
    field->ReadDocs(term, acceptor, TestAccount());
    // no calls after false returned
    ASSERT_EQ(1, calls);
  }

  // regular term acceptor filtered
  {
    std::array<irs::doc_id_t, 10> docs{};
    auto begin = docs.begin();
    auto end = docs.end();
    auto* field = segment.Field(kDuplicatedFieldId);
    ASSERT_NE(nullptr, field);
    const auto term = irs::ViewCast<irs::byte_type>("abcd"sv);
    auto acceptor = [&](irs::doc_id_t doc) {
      if (doc != 1) {
        *begin++ = doc;
      }
      return begin != end;
    };
    field->ReadDocs(term, acceptor, TestAccount());
    const auto size = std::distance(docs.begin(), begin);
    ASSERT_EQ(5, size);
    ASSERT_EQ(5, docs[0]);
    ASSERT_EQ(11, docs[1]);
    ASSERT_EQ(21, docs[2]);
    ASSERT_EQ(27, docs[3]);
    ASSERT_EQ(31, docs[4]);
    ASSERT_TRUE(std::all_of(std::next(docs.begin(), size), docs.end(),
                            [](auto v) { return v == 0; }));
  }
}

TEST_P(IndexTestCase, reuse_segment_writer) {
  tests::JsonDocGenerator gen0(resource("serene_demo.json"),
                               &tests::GenericJsonFieldFactory);
  tests::JsonDocGenerator gen1(resource("simple_sequential.json"),
                               &tests::GenericJsonFieldFactory);
  auto writer = open_writer(tests::kOmCreate);

  // populate initial 2 very small segments
  {
    auto& index_ref = const_cast<tests::index_t&>(index());
    index_ref.emplace_back();
    gen0.reset();
    write_segment(writer, index_ref.back(), gen0);
    dir().Commit(writer);
  }

  {
    auto& index_ref = const_cast<tests::index_t&>(index());
    index_ref.emplace_back();
    gen1.reset();
    write_segment(writer, index_ref.back(), gen1);
    dir().Commit(writer);
  }

  // populate initial small segment
  {
    auto& index_ref = const_cast<tests::index_t&>(index());
    index_ref.emplace_back();
    gen0.reset();
    write_segment(writer, index_ref.back(), gen0);
    gen1.reset();
    write_segment(writer, index_ref.back(), gen1);
    dir().Commit(writer);
  }

  // populate initial large segment
  {
    auto& index_ref = const_cast<tests::index_t&>(index());
    index_ref.emplace_back();

    for (size_t i = 100; i > 0; --i) {
      gen0.reset();
      write_segment(writer, index_ref.back(), gen0);
      gen1.reset();
      write_segment(writer, index_ref.back(), gen1);
    }

    dir().Commit(writer);
  }

  // populate and validate small segments in hopes of triggering SegmentWriter
  // reuse 10 iterations, although 2 should be enough since
  // index_wirter::flush_context_pool_.size() == 2
  for (size_t i = 10; i > 0; --i) {
    auto& index_ref = const_cast<tests::index_t&>(index());
    index_ref.emplace_back();

    // add varying sized segments
    for (size_t j = 0; j < i; ++j) {
      // add test documents
      if (i % 3 == 0 || i % 3 == 1) {
        gen0.reset();
        write_segment(writer, index_ref.back(), gen0);
      }

      // add different test docs (overlap to make every 3rd segment contain
      // docs from both sources)
      if (i % 3 == 1 || i % 3 == 2) {
        gen1.reset();
        write_segment(writer, index_ref.back(), gen1);
      }
    }

    dir().Commit(writer);
  }

  assert_index();

  // merge all segments
  {
    dir().Merge(
      irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()));
    dir().Commit(writer);
  }
}

TEST_P(IndexTestCase, segment_column_user_system) {
  tests::JsonDocGenerator gen(
    resource("simple_sequential.json"),
    [](tests::Document& doc, const std::string& name,
       const tests::JsonDocGenerator::JsonValue& data) {
      // add 2 identical fields (without storing) to trigger non-default
      // norm value
      if (data.is_string()) {
        {
          auto f = std::make_shared<tests::StringField>(name, data.str);
          f->id = tests::FieldIdFor(name);
          doc.insert(std::move(f));
        }
      }
    });

  // document to add a system column not present in subsequent documents
  tests::Document doc0;

  // add 2 identical fields (without storing) to trigger non-default norm
  // value
  for (size_t i = 2; i; --i) {
    auto f = std::make_shared<tests::StringField>("test-field", "test-value",
                                                  irs::IndexFeatures::Norm);
    f->id = kTestFieldId;
    doc0.insert(std::move(f), true, false);
  }

  const tests::Document* doc1 = gen.next();
  const tests::Document* doc2 = gen.next();

  auto opts = tests::IndexOptions{};

  auto writer = open_writer(tests::kOmCreate, std::move(opts));

  ASSERT_TRUE(Insert(writer, doc0.indexed.begin(), doc0.indexed.end()));
  ASSERT_TRUE(InsertWithName(writer, *doc1));
  ASSERT_TRUE(InsertWithName(writer, *doc2));
  dir().Commit(writer);

  std::unordered_set<std::string_view> expected_name = {"A", "B"};

  // validate segment
  auto reader = dir().Read();
  ASSERT_EQ(1, reader.size());
  auto& segment = reader[0];     // assume 0 is id of first/only segment
  ASSERT_EQ(3, segment.Docs());  // total count of documents

  auto* field =
    segment.Field(kTestFieldId);  // 'norm' column added by doc0 above
  ASSERT_NE(nullptr, field);

  ASSERT_TRUE(
    irs::IsSubsetOf(irs::IndexFeatures::Norm, field->meta().index_features));
  ASSERT_TRUE(irs::field_limits::valid(field->meta().norm));

  // Per-field norm column is exposed through SegmentView::Norms()
  // (point reads only -- no iterator). Make sure the segment
  // actually surfaces it before we move on to the cs read-back path.
  irs::PlanMemory norms_memory{TestAlloc().Budget()};
  ASSERT_NE(nullptr, segment.Norms(norms_memory, field->meta().norm));

  const auto* column = segment.Column(kNameColumnId);
  ASSERT_NE(nullptr, column);
  irs::tests::BlobPointReader values{segment, *column};
  ASSERT_EQ(expected_name.size() + 1,
            segment.Docs());  // total count of documents (+1 for doc0)
  auto terms = segment.Field(kSameFieldId);
  ASSERT_NE(nullptr, terms);
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  auto term_itr = terms->iterator(arena);
  ASSERT_TRUE(term_itr->next());

  for (auto docs_itr =
         tests::Docs(term_itr->postings(irs::IndexFeatures::None));
       !irs::doc_limits::eof(docs_itr->Next());) {
    ASSERT_EQ(1,
              expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
                values, docs_itr->Value())));
  }

  ASSERT_TRUE(expected_name.empty());
}

TEST_P(IndexTestCase, segment_compact_policy) {
  tests::JsonDocGenerator gen(
    resource("simple_sequential.json"),
    [](tests::Document& doc, const std::string& name,
       const tests::JsonDocGenerator::JsonValue& data) {
      if (data.is_string()) {
        {
          auto f = std::make_shared<tests::StringField>(name, data.str);
          f->id = tests::FieldIdFor(name);
          doc.insert(std::move(f));
        }
      }
    });

  const tests::Document* doc1 = gen.next();
  const tests::Document* doc2 = gen.next();
  const tests::Document* doc3 = gen.next();
  const tests::Document* doc4 = gen.next();
  const tests::Document* doc5 = gen.next();
  const tests::Document* doc6 = gen.next();

  // bytes size policy (merge)
  {
    auto writer = open_writer(tests::kOmCreate);

    ASSERT_TRUE(InsertWithName(writer, *doc1));
    ASSERT_TRUE(InsertWithName(writer, *doc2));
    ASSERT_TRUE(InsertWithName(writer, *doc3));
    ASSERT_TRUE(InsertWithName(writer, *doc4));
    dir().Commit(writer);
    ASSERT_TRUE(InsertWithName(writer, *doc5));
    dir().Commit(writer);
    ASSERT_TRUE(InsertWithName(writer, *doc6));
    dir().Commit(writer);
    irs::index_utils::CompactionBytes options;
    options.threshold = 1;
    dir().Merge(
      irs::index_utils::MakePolicy(options));  // value garanteeing merge
    dir().Commit(writer);

    auto reader = dir().Read();
    ASSERT_EQ(2, reader.size());  // 1+(2|3)

    // check 1st segment
    {
      std::unordered_set<std::string_view> expected_name = {"A", "B", "C", "D"};
      auto& segment = reader[0];
      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      ASSERT_EQ(expected_name.size(),
                segment.Docs());  // total count of documents
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }

    // check 2nd (merged) segment
    {
      std::unordered_set<std::string_view> expected_name = {"E", "F"};
      auto& segment = reader[1];
      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      ASSERT_EQ(expected_name.size(),
                segment.Docs());  // total count of documents
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }
  }

  // bytes size policy (not modified)
  {
    auto writer = open_writer(tests::kOmCreate);

    ASSERT_TRUE(InsertWithName(writer, *doc1));
    ASSERT_TRUE(InsertWithName(writer, *doc2));
    ASSERT_TRUE(InsertWithName(writer, *doc3));
    ASSERT_TRUE(InsertWithName(writer, *doc4));
    dir().Commit(writer);
    ASSERT_TRUE(InsertWithName(writer, *doc5));
    dir().Commit(writer);
    irs::index_utils::CompactionBytes options;
    options.threshold = 0;
    dir().Merge(
      irs::index_utils::MakePolicy(options));  // value garanteeing non-merge
    dir().Commit(writer);

    auto reader = dir().Read();
    ASSERT_EQ(2, reader.size());

    {
      std::unordered_set<std::string_view> expected_name = {"A", "B", "C", "D"};

      auto& segment = reader[0];  // assume 0 is id of first segment
      ASSERT_EQ(expected_name.size(),
                segment.Docs());  // total count of documents
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }

    {
      std::unordered_set<std::string_view> expected_name = {"E"};

      auto& segment = reader[1];  // assume 1 is id of second segment
      ASSERT_EQ(expected_name.size(),
                segment.Docs());  // total count of documents
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }
  }

  // valid segment bytes_accum policy (merge)
  {
    auto writer = open_writer(tests::kOmCreate);

    ASSERT_TRUE(InsertWithName(writer, *doc1));
    dir().Commit(writer);
    ASSERT_TRUE(InsertWithName(writer, *doc2));
    dir().Commit(writer);
    irs::index_utils::CompactionBytesAccum options;
    options.threshold = 1;
    dir().Merge(
      irs::index_utils::MakePolicy(options));  // value garanteeing merge
    dir().Commit(writer);
    // segments merged because segment[0] is a candidate and needs to be
    // merged with something

    std::unordered_set<std::string_view> expected_name = {"A", "B"};

    auto reader = dir().Read();
    ASSERT_EQ(1, reader.size());
    auto& segment = reader[0];  // assume 0 is id of first/only segment
    ASSERT_EQ(expected_name.size(),
              segment.Docs());  // total count of documents
    auto terms = segment.Field(kSameFieldId);
    ASSERT_NE(nullptr, terms);
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    auto term_itr = terms->iterator(arena);
    ASSERT_TRUE(term_itr->next());

    const auto* column = segment.Column(kNameColumnId);
    ASSERT_NE(nullptr, column);
    irs::tests::BlobPointReader values{segment, *column};
    for (auto docs_itr =
           tests::Docs(term_itr->postings(irs::IndexFeatures::None));
         !irs::doc_limits::eof(docs_itr->Next());) {
      ASSERT_EQ(1,
                expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
                  values, docs_itr->Value())));
    }

    ASSERT_TRUE(expected_name.empty());
  }

  // valid segment bytes_accum policy (not modified)
  {
    auto writer = open_writer(tests::kOmCreate);

    ASSERT_TRUE(InsertWithName(writer, *doc1));
    dir().Commit(writer);
    ASSERT_TRUE(InsertWithName(writer, *doc2));
    dir().Commit(writer);
    irs::index_utils::CompactionBytesAccum options;
    options.threshold = 0;
    dir().Merge(
      irs::index_utils::MakePolicy(options));  // value garanteeing non-merge
    dir().Commit(writer);

    auto reader = dir().Read();
    ASSERT_EQ(2, reader.size());

    {
      std::unordered_set<std::string_view> expected_name = {"A"};

      auto& segment = reader[0];  // assume 0 is id of first segment
      ASSERT_EQ(expected_name.size(),
                segment.Docs());  // total count of documents
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }

    {
      std::unordered_set<std::string_view> expected_name = {"B"};

      auto& segment = reader[1];  // assume 1 is id of second segment
      ASSERT_EQ(expected_name.size(), segment.Docs());
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }
  }

  // valid docs count policy (merge)
  {
    auto query_doc2_doc3_doc4 = MakeByTerms(kNameFieldId, {"B", "C", "D"});
    auto writer = open_writer(tests::kOmCreate);

    ASSERT_TRUE(InsertWithName(writer, *doc1));
    ASSERT_TRUE(InsertWithName(writer, *doc2));
    ASSERT_TRUE(InsertWithName(writer, *doc3));
    ASSERT_TRUE(InsertWithName(writer, *doc4));
    dir().Commit(writer);
    tests::Remove(dir(), query_doc2_doc3_doc4);
    ASSERT_TRUE(InsertWithName(writer, *doc5));
    dir().Commit(writer);
    irs::index_utils::CompactionDocsLive options;
    options.threshold = 1;
    dir().Merge(
      irs::index_utils::MakePolicy(options));  // value garanteeing merge
    dir().Commit(writer);

    std::unordered_set<std::string_view> expected_name = {"A", "E"};

    auto reader = dir().Read();
    ASSERT_EQ(1, reader.size());
    auto& segment = reader[0];  // assume 0 is id of first/only segment
    ASSERT_EQ(expected_name.size(),
              segment.Docs());  // total count of documents
    auto terms = segment.Field(kSameFieldId);
    ASSERT_NE(nullptr, terms);
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    auto term_itr = terms->iterator(arena);
    ASSERT_TRUE(term_itr->next());

    const auto* column = segment.Column(kNameColumnId);
    ASSERT_NE(nullptr, column);
    irs::tests::BlobPointReader values{segment, *column};
    for (auto docs_itr =
           tests::Docs(term_itr->postings(irs::IndexFeatures::None));
         !irs::doc_limits::eof(docs_itr->Next());) {
      ASSERT_EQ(1,
                expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
                  values, docs_itr->Value())));
    }

    ASSERT_TRUE(expected_name.empty());
  }

  // valid docs count policy (not modified)
  {
    auto query_doc2_doc3_doc4 = MakeByTerms(kNameFieldId, {"B", "C", "D"});
    auto writer = open_writer(tests::kOmCreate);

    ASSERT_TRUE(InsertWithName(writer, *doc1));
    ASSERT_TRUE(InsertWithName(writer, *doc2));
    ASSERT_TRUE(InsertWithName(writer, *doc3));
    ASSERT_TRUE(InsertWithName(writer, *doc4));
    dir().Commit(writer);
    tests::Remove(dir(), query_doc2_doc3_doc4);
    ASSERT_TRUE(InsertWithName(writer, *doc5));
    dir().Commit(writer);
    irs::index_utils::CompactionDocsLive options;
    options.threshold = 0;
    dir().Merge(
      irs::index_utils::MakePolicy(options));  // value garanteeing non-merge
    dir().Commit(writer);

    auto reader = dir().Read();
    ASSERT_EQ(2, reader.size());

    {
      std::unordered_set<std::string_view> expected_name = {"A"};

      auto& segment = reader[0];  // assume 0 is id of first segment
      ASSERT_EQ(expected_name.size() + 3,
                segment.Docs());  // total count of documents (+3 ==
                                  // B, C, D masked)
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      for (auto docs_itr = tests::MaskPostings(
             segment, term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }

    {
      std::unordered_set<std::string_view> expected_name = {"E"};

      auto& segment = reader[1];  // assume 1 is id of second segment
      ASSERT_EQ(expected_name.size(),
                segment.Docs());  // total count of documents
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }
  }

  // valid segment fill policy (merge)
  {
    auto query_doc2_doc4 = MakeByTerms(kNameFieldId, {"B", "D"});
    auto writer = open_writer(tests::kOmCreate);

    ASSERT_TRUE(InsertWithName(writer, *doc1));
    ASSERT_TRUE(InsertWithName(writer, *doc2));
    dir().Commit(writer);
    ASSERT_TRUE(InsertWithName(writer, *doc3));
    ASSERT_TRUE(InsertWithName(writer, *doc4));
    dir().Commit(writer);
    tests::Remove(dir(), query_doc2_doc4);
    dir().Commit(writer);
    irs::index_utils::CompactionDocsFill options;
    options.threshold = 1;
    dir().Merge(
      irs::index_utils::MakePolicy(options));  // value garanteeing merge
    dir().Commit(writer);

    std::unordered_set<std::string_view> expected_name = {"A", "C"};

    auto reader = dir().Read();
    ASSERT_EQ(1, reader.size());
    auto& segment = reader[0];  // assume 0 is id of first/only segment
    ASSERT_EQ(expected_name.size(),
              segment.Docs());  // total count of documents
    auto terms = segment.Field(kSameFieldId);
    ASSERT_NE(nullptr, terms);
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    auto term_itr = terms->iterator(arena);
    ASSERT_TRUE(term_itr->next());

    const auto* column = segment.Column(kNameColumnId);
    ASSERT_NE(nullptr, column);
    irs::tests::BlobPointReader values{segment, *column};
    for (auto docs_itr =
           tests::Docs(term_itr->postings(irs::IndexFeatures::None));
         !irs::doc_limits::eof(docs_itr->Next());) {
      ASSERT_EQ(1,
                expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
                  values, docs_itr->Value())));
    }

    ASSERT_TRUE(expected_name.empty());
  }

  // valid segment fill policy (not modified)
  {
    auto query_doc2_doc4 = MakeByTerms(kNameFieldId, {"B", "D"});
    auto writer = open_writer(tests::kOmCreate);

    ASSERT_TRUE(InsertWithName(writer, *doc1));
    ASSERT_TRUE(InsertWithName(writer, *doc2));
    dir().Commit(writer);
    ASSERT_TRUE(InsertWithName(writer, *doc3));
    ASSERT_TRUE(InsertWithName(writer, *doc4));
    dir().Commit(writer);
    tests::Remove(dir(), query_doc2_doc4);
    dir().Commit(writer);
    irs::index_utils::CompactionDocsFill options;
    options.threshold = 0;
    dir().Merge(
      irs::index_utils::MakePolicy(options));  // value garanteeing non-merge
    dir().Commit(writer);

    auto reader = dir().Read();
    ASSERT_EQ(2, reader.size());

    {
      std::unordered_set<std::string_view> expected_name = {"A"};

      auto& segment = reader[0];  // assume 0 is id of first segment
      ASSERT_EQ(expected_name.size() + 1,
                segment.Docs());  // total count of documents (+1 == B masked)
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      for (auto docs_itr = tests::MaskPostings(
             segment, term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }

    {
      std::unordered_set<std::string_view> expected_name = {"C"};

      auto& segment = reader[1];  // assume 1 is id of second segment
      ASSERT_EQ(expected_name.size() + 1,
                segment.Docs());  // total count of documents (+1 == D masked)
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      for (auto docs_itr = tests::MaskPostings(
             segment, term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }
  }
}

TEST_P(IndexTestCase, compact_progress) {
  tests::JsonDocGenerator gen(TestBase::resource("simple_sequential.json"),
                              &tests::GenericJsonFieldFactory);
  auto* doc1 = gen.next();
  auto* doc2 = gen.next();
  auto policy =
    irs::index_utils::MakePolicy(irs::index_utils::CompactionCount());

  // test default progress (false)
  {
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    auto writer = dir.Session();
    ASSERT_TRUE(InsertWithName(writer, *doc1));
    dir.Commit(writer);  // create segment0
    ASSERT_TRUE(InsertWithName(writer, *doc2));
    dir.Commit(writer);  // create segment1

    auto reader = dir.Read();

    ASSERT_EQ(2, reader.size());
    ASSERT_EQ(1, reader[0].Docs());
    ASSERT_EQ(1, reader[1].Docs());

    irs::MergeWriter::FlushProgress progress;

    ASSERT_NE(0, dir.Merge(policy, {}, progress));
    dir.Commit(writer);  // write compacted segment
    reader = dir.Read();

    ASSERT_EQ(1, reader.size());
    ASSERT_EQ(2, reader[0].Docs());
  }

  // test always-false progress
  {
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    auto writer = dir.Session();
    ASSERT_TRUE(InsertWithName(writer, *doc1));
    dir.Commit(writer);  // create segment0
    ASSERT_TRUE(InsertWithName(writer, *doc2));
    dir.Commit(writer);  // create segment1

    auto reader = dir.Read();

    ASSERT_EQ(2, reader.size());
    ASSERT_EQ(1, reader[0].Docs());
    ASSERT_EQ(1, reader[1].Docs());

    irs::MergeWriter::FlushProgress progress = []() -> bool { return false; };

    ASSERT_EQ(0, dir.Merge(policy, {}, progress));
    dir.Commit(writer);  // write compacted segment
    reader = dir.Read();

    ASSERT_EQ(2, reader.size());
    ASSERT_EQ(1, reader[0].Docs());
    ASSERT_EQ(1, reader[1].Docs());
  }

  size_t progress_call_count = 0;

  const size_t max_docs = 32768;

  // test always-true progress
  {
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    auto writer = dir.Session();

    for (size_t size = 0; size < max_docs; ++size) {
      ASSERT_TRUE(InsertWithName(writer, *doc1));
    }
    dir.Commit(writer);  // create segment0

    for (size_t size = 0; size < max_docs; ++size) {
      ASSERT_TRUE(InsertWithName(writer, *doc2));
    }
    dir.Commit(writer);  // create segment1
    auto reader = dir.Read();

    ASSERT_EQ(2, reader.size());
    ASSERT_EQ(max_docs, reader[0].Docs());
    ASSERT_EQ(max_docs, reader[1].Docs());

    irs::MergeWriter::FlushProgress progress =
      [&progress_call_count]() -> bool {
      ++progress_call_count;
      return true;
    };

    ASSERT_NE(0, dir.Merge(policy, {}, progress));
    dir.Commit(writer);  // write compacted segment
    reader = dir.Read();

    ASSERT_EQ(1, reader.size());
    ASSERT_EQ(2 * max_docs, reader[0].Docs());
  }

  // there should have been at least some calls
  ASSERT_TRUE(progress_call_count);

  // test limited-true progress
  // +1 for pre-decrement in 'progress'
  for (size_t i = 1; i < progress_call_count; ++i) {
    size_t call_count = i;
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    auto writer = dir.Session();
    for (size_t size = 0; size < max_docs; ++size) {
      ASSERT_TRUE(InsertWithName(writer, *doc1));
    }
    dir.Commit(writer);  // create segment0

    for (size_t size = 0; size < max_docs; ++size) {
      ASSERT_TRUE(InsertWithName(writer, *doc2));
    }
    dir.Commit(writer);  // create segment0
    auto reader = dir.Read();

    ASSERT_EQ(2, reader.size());
    ASSERT_EQ(max_docs, reader[0].Docs());
    ASSERT_EQ(max_docs, reader[1].Docs());

    irs::MergeWriter::FlushProgress progress = [&call_count]() -> bool {
      return --call_count;
    };

    ASSERT_EQ(0, dir.Merge(policy, {}, progress));
    dir.Commit(writer);  // write compacted segment

    reader = dir.Read();

    ASSERT_EQ(2, reader.size());
    ASSERT_EQ(max_docs, reader[0].Docs());
    ASSERT_EQ(max_docs, reader[1].Docs());
  }
}

TEST_P(IndexTestCase, segment_options) {
  tests::JsonDocGenerator gen(
    resource("simple_sequential.json"),
    [](tests::Document& doc, const std::string& name,
       const tests::JsonDocGenerator::JsonValue& data) {
      if (data.is_string()) {
        {
          auto f = std::make_shared<tests::StringField>(name, data.str);
          f->id = tests::FieldIdFor(name);
          doc.insert(std::move(f));
        }
      }
    });

  const tests::Document* doc1 = gen.next();
  const tests::Document* doc2 = gen.next();

  // segment_docs_max
  {
    auto writer = open_writer(tests::kOmCreate, {.limits = {.docs = 1}});

    ASSERT_TRUE(InsertWithName(writer, *doc1));

    ASSERT_TRUE(InsertWithName(writer, *doc2));

    dir().Commit(writer);

    auto reader = dir().Read();
    ASSERT_EQ(2, reader.size());  // 1+2

    // check 1st segment
    {
      std::unordered_set<std::string_view> expected_name = {"A"};
      auto& segment = reader[0];
      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      ASSERT_EQ(expected_name.size(),
                segment.Docs());  // total count of documents
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }

    // check 2nd segment
    {
      std::unordered_set<std::string_view> expected_name = {"B"};
      auto& segment = reader[1];
      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      ASSERT_EQ(expected_name.size(),
                segment.Docs());  // total count of documents
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }
  }

  // segment_memory_max
  {
    auto writer = open_writer(tests::kOmCreate, {.limits = {.memory = 1}});

    ASSERT_TRUE(InsertWithName(writer, *doc1));

    ASSERT_TRUE(InsertWithName(writer, *doc2));

    dir().Commit(writer);

    auto reader = dir().Read();
    ASSERT_EQ(2, reader.size());  // 1+2

    // check 1st segment
    {
      std::unordered_set<std::string_view> expected_name = {"A"};
      auto& segment = reader[0];
      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      // total count of documents
      ASSERT_EQ(expected_name.size(), segment.Docs());
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }

    // check 2nd segment
    {
      std::unordered_set<std::string_view> expected_name = {"B"};
      auto& segment = reader[1];
      const auto* column = segment.Column(kNameColumnId);
      ASSERT_NE(nullptr, column);
      irs::tests::BlobPointReader values{segment, *column};
      // total count of documents
      ASSERT_EQ(expected_name.size(), segment.Docs());
      auto terms = segment.Field(kSameFieldId);
      ASSERT_NE(nullptr, terms);
      irs::LocalBudget arena_budget{TestAccount()};
      irs::ArenaAllocator arena{arena_budget};
      auto term_itr = terms->iterator(arena);
      ASSERT_TRUE(term_itr->next());

      for (auto docs_itr =
             tests::Docs(term_itr->postings(irs::IndexFeatures::None));
           !irs::doc_limits::eof(docs_itr->Next());) {
        ASSERT_EQ(
          1, expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
               values, docs_itr->Value())));
      }

      ASSERT_TRUE(expected_name.empty());
    }
  }
}

namespace {

struct NoNormsEmptyTokenizer final
  : tests::MockTokenizer<NoNormsEmptyTokenizer> {
  static constexpr std::string_view type_name() noexcept {
    return "NoNormsEmptyTokenizer";
  }
  template<irs::TokenLayout>
  bool DoFill(duckdb::string_t, irs::TokenSink&) {
    return true;
  }
};

}  // namespace

TEST_P(IndexTestCase, ensure_no_empty_norms_written) {
  struct EmptyField {
    irs::field_id Id() const { return kTestFieldId; }
    std::string_view Name() const { return "test"; }
    irs::IndexFeatures GetIndexFeatures() const {
      return irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
             irs::IndexFeatures::Norm;
    }
    irs::analysis::Tokenizer& GetTokens() const noexcept { return stream; }
    std::string_view Value() const noexcept { return {}; }

    mutable NoNormsEmptyTokenizer stream;
  } empty;

  {
    auto opts = tests::IndexOptions{};

    auto writer = open_writer(tests::kOmCreate, std::move(opts));

    // no norms is written as there is nothing to index
    {
      auto& docs = writer;
      {
        auto doc = docs.Insert();
        ASSERT_TRUE(tests::InsertField(doc, empty));
      }
    }

    // we don't write default norms
    {
      const tests::StringField field(static_cast<std::string>(empty.Name()),
                                     "bar", empty.GetIndexFeatures());
      auto& docs = writer;
      {
        auto doc = docs.Insert();
        ASSERT_TRUE(tests::InsertField(doc, field));
      }
    }

    {
      const tests::StringField field(static_cast<std::string>(empty.Name()),
                                     "bar", empty.GetIndexFeatures());
      auto& docs = writer;
      {
        auto doc = docs.Insert();
        ASSERT_TRUE(tests::InsertField(doc, field));
        ASSERT_TRUE(tests::InsertField(doc, field));
      }
    }

    dir().Commit(writer);
  }

  {
    auto reader = dir().Read();
    ASSERT_EQ(1, reader.size());
    auto& segment = (reader)[0];
    ASSERT_EQ(3, segment.Docs());
    ASSERT_EQ(3, segment.LiveDocs());

    const auto ids = segment.FieldIds();
    ASSERT_EQ(1u, ids.size());
    const auto* field_reader = segment.Field(ids.front());
    ASSERT_NE(nullptr, field_reader);
    ASSERT_EQ(ids.front(), field_reader->meta().id);
    ASSERT_TRUE(irs::IsSubsetOf(irs::IndexFeatures::Norm,
                                field_reader->meta().index_features));
    const auto norm = field_reader->meta().norm;
    ASSERT_TRUE(irs::field_limits::valid(norm));

    irs::PlanMemory memory{TestAlloc().Budget()};
    auto norm_reader = segment.Norms(memory, norm);
    ASSERT_NE(nullptr, norm_reader);
    EXPECT_EQ(norm_reader->Get(1), 0);
    EXPECT_EQ(norm_reader->Get(2), 1);
    EXPECT_EQ(norm_reader->Get(3), 2);
  }
}

static const auto kTestDirs = ::testing::ValuesIn(tests::kDirParams);

static const auto kTestValues = ::testing::Combine(kTestDirs);

INSTANTIATE_TEST_SUITE_P(index_test_15, IndexTestCase, kTestValues,
                         IndexTestCase::to_string);
