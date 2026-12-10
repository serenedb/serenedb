////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
#include <absl/container/flat_hash_map.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <fcntl.h>
#include <openssl/evp.h>
#include <simdjson.h>
#include <unistd.h>
#include <zlib.h>

#include <bit>
#include <chrono>
#include <cstdio>
#include <deque>
#include <fstream>
#include <functional>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/query_context.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/search/count/root.hpp>
#include <iresearch/search/docs/root.hpp>
#include <iresearch/search/fill/node.hpp>
#include <iresearch/search/filters/filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/hits/root.hpp>
#include <iresearch/search/lead/node.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/search/top/root.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <iresearch/utils/serializer.hpp>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "executor.h"
#include "formats/column/test_cs_helpers.hpp"
#include "index_builder.h"
#include "insert_field.hpp"
#include "search/filter_test_case_base.hpp"
#include "search/search_fields.hpp"
#include "server/utils/simdjson_sink.h"
#include "tests_shared.hpp"

namespace {

inline constexpr irs::field_id kIdId = 1;
inline constexpr irs::field_id kBucketId = 3;
inline constexpr size_t kBucketCount = 1000;

size_t gBucketCount = kBucketCount;
bool gBucketField = false;

uint64_t Fnv1a(std::string_view value) noexcept {
  uint64_t hash = 14695981039346656037ULL;
  for (const char c : value) {
    hash ^= static_cast<unsigned char>(c);
    hash *= 1099511628211ULL;
  }
  return hash;
}

std::string BucketToken(size_t bucket) { return absl::StrCat("bkt", bucket); }

size_t BucketOf(std::string_view id) noexcept {
  return static_cast<size_t>(Fnv1a(id) % gBucketCount);
}

enum class DeletePattern {
  Uniform,
  Clustered,
  Range,
};

inline constexpr uint64_t kClusterRun = 512;

DeletePattern gDeletePattern = DeletePattern::Uniform;
uint32_t gSegmentDocs = 0;
std::vector<std::string> gTags;
uint64_t gCorpusDocs = 0;
uint64_t gDocPosition = 0;

size_t BucketAt(std::string_view id, uint64_t position) noexcept {
  switch (gDeletePattern) {
    case DeletePattern::Uniform:
      return BucketOf(id);
    case DeletePattern::Clustered: {
      const auto run = position / kClusterRun;
      return static_cast<size_t>(
        Fnv1a({reinterpret_cast<const char*>(&run), sizeof(run)}) %
        gBucketCount);
    }
    case DeletePattern::Range:
      return static_cast<size_t>(position * gBucketCount /
                                 std::max<uint64_t>(gCorpusDocs, 1));
  }
  return 0;
}

uint64_t CountLines(const std::string& path) {
  std::ifstream in{path, std::ios::binary};
  std::vector<char> buf(size_t{1} << 20);
  uint64_t lines = 0;
  while (in.read(buf.data(), static_cast<std::streamsize>(buf.size())) ||
         in.gcount() > 0) {
    lines += static_cast<uint64_t>(
      std::count(buf.data(), buf.data() + in.gcount(), '\n'));
  }
  return lines;
}

void DecodeMask(const uint64_t* mask, size_t mask_words, irs::doc_id_t base,
                std::vector<irs::doc_id_t>& docs) {
  for (size_t w = 0; w < mask_words; ++w) {
    for (auto bits = mask[w]; bits; bits = irs::PopBit(bits)) {
      docs.push_back(
        base + static_cast<irs::doc_id_t>(w * 64 + std::countr_zero(bits)));
    }
  }
}

// Reference fill: advance one doc at a time up to `window_max`.
void FillViaAdvance(tests::LeadCursor& iter, irs::doc_id_t window_max,
                    std::vector<irs::doc_id_t>& docs) {
  auto doc = iter.Value();
  while (!irs::doc_limits::eof(doc) && doc < window_max) {
    docs.push_back(doc);
    doc = iter.Next();
  }
}

// The fill plan of one query, walked window by window. A window is opened
// wherever the caller says, so the same plan answers a contiguous walk and a
// walk that jumps forward.
class WindowFiller {
 public:
  explicit WindowFiller(irs::fill::Node::ptr fill) noexcept
    : _fill{std::move(fill)} {}

  void Fill(irs::doc_id_t window_min, irs::doc_id_t window_max,
            std::vector<irs::doc_id_t>& docs) {
    const size_t mask_words = (window_max - window_min + 63) / 64;
    _mask.assign(mask_words, 0);
    _next = _fill->FillOr(window_min, window_max, _mask.data());
    DecodeMask(_mask.data(), mask_words, window_min, docs);
  }

  bool Eof() const noexcept { return irs::doc_limits::eof(_next); }

 private:
  irs::fill::Node::ptr _fill = nullptr;
  std::vector<uint64_t> _mask;
  irs::doc_id_t _next = irs::doc_limits::invalid();
};

// Operation applied to the reference iterator before each window fill. Where
// it lands is where the next window opens, so the fill plan stays in step
// without a reposition of its own.
using BeforeWindowFunc =
  std::function<void(tests::LeadCursor& iter, irs::doc_id_t window_min)>;

BeforeWindowFunc SeekToWindow() {
  return [](tests::LeadCursor& iter, irs::doc_id_t window_min) {
    iter.Seek(window_min);
  };
}

BeforeWindowFunc AdvanceSkip(size_t count) {
  return [count](tests::LeadCursor& iter, irs::doc_id_t /*window_min*/) {
    for (size_t i = 0; i < count && !irs::doc_limits::eof(iter.Value()); ++i) {
      iter.Next();
    }
  };
}

BeforeWindowFunc SeekSkip(irs::doc_id_t delta) {
  return [delta](tests::LeadCursor& iter, irs::doc_id_t /*window_min*/) {
    if (const auto doc = iter.Value();
        irs::doc_limits::valid(doc) && !irs::doc_limits::eof(doc)) {
      iter.Seek(doc + delta);
    }
  };
}

BeforeWindowFunc Cycle(std::vector<BeforeWindowFunc> ops, size_t num_iters) {
  return [ops = std::move(ops), num_iters, idx = size_t{0}](
           tests::LeadCursor& iter, irs::doc_id_t window_min) mutable {
    if (const auto& op = ops[(idx / num_iters) % ops.size()]) {
      op(iter, window_min);
    }
    ++idx;
  };
}

// Walk a lead plan and a fill plan window-by-window over
// [doc_limits::min(), max_doc). Before each window, `before_window` runs on
// the lead; the window then opens where the lead stands, so both sides see
// the same range. Returns total number of documents seen.
size_t CompareWindowByWindow(tests::LeadCursor& reference_iter,
                             WindowFiller& test_filler, irs::doc_id_t max_doc,
                             irs::doc_id_t window_size,
                             const BeforeWindowFunc& before_window = {}) {
  size_t total_docs = 0;
  std::vector<irs::doc_id_t> reference_docs;
  std::vector<irs::doc_id_t> test_docs;

  irs::doc_id_t window_min = irs::doc_limits::min();
  while (window_min < max_doc) {
    if (before_window) {
      before_window(reference_iter, window_min);
    }

    const auto pos = reference_iter.Value();
    if (irs::doc_limits::eof(pos)) {
      break;
    }
    if (irs::doc_limits::valid(pos) && pos > window_min) {
      window_min = pos;
    }
    if (window_min >= max_doc) {
      break;
    }
    const auto window_max = std::min(window_min + window_size, max_doc);

    reference_docs.clear();
    test_docs.clear();
    FillViaAdvance(reference_iter, window_max, reference_docs);
    test_filler.Fill(window_min, window_max, test_docs);

    if (test_docs != reference_docs) {
      std::vector<irs::doc_id_t> only_in_reference;
      std::vector<irs::doc_id_t> only_in_test;
      absl::c_set_difference(reference_docs, test_docs,
                             std::back_inserter(only_in_reference));
      absl::c_set_difference(test_docs, reference_docs,
                             std::back_inserter(only_in_test));
      auto format = [](const std::vector<irs::doc_id_t>& v) {
        return absl::StrCat("{", absl::StrJoin(v, ", "), "}");
      };
      ADD_FAILURE() << "window [" << window_min << ", " << window_max << "): "
                    << "reference=" << reference_docs.size()
                    << " test=" << test_docs.size()
                    << " only_in_reference=" << format(only_in_reference)
                    << " only_in_test=" << format(only_in_test);
    }
    total_docs += reference_docs.size();

    const bool reference_eof = irs::doc_limits::eof(reference_iter.Value());
    if (reference_eof || test_filler.Eof()) {
      EXPECT_EQ(reference_eof, test_filler.Eof())
        << "EOF disagreement at window [" << window_min << ", " << window_max
        << ")";
      break;
    }
    window_min = window_max;
  }

  return total_docs;
}

// The batched emit plan against the same query's lead plan: same documents,
// same order, whatever capacity the batches are drained at.
size_t CompareEmitDocs(tests::LeadCursor& reference_iter, irs::docs::Root& root,
                       uint32_t capacity, irs::doc_id_t docs_count) {
  std::vector<irs::doc_id_t> reference_docs;
  while (!irs::doc_limits::eof(reference_iter.Next())) {
    reference_docs.push_back(reference_iter.Value());
  }

  std::vector<irs::doc_id_t> test_docs;
  std::vector<irs::doc_id_t> buf(capacity + irs::doc_limits::kDocsSlack);
  const auto end = irs::doc_limits::min() + docs_count;
  for (auto min = irs::doc_limits::min(); min < end; min += capacity) {
    const auto max = std::min<irs::doc_id_t>(min + capacity, end);
    const auto n = root.Run(min, max, buf.data());
    test_docs.insert(test_docs.end(), buf.begin(), buf.begin() + n);
  }

  EXPECT_EQ(reference_docs, test_docs);
  return reference_docs.size();
}

struct IteratorFactory {
  std::string name;
  std::function<irs::QueryBuilder::ptr(irs::QueryMemory&,
                                       const irs::SegmentView&)>
    prepare;
};

IteratorFactory QueryIterator(bench::Executor& executor,
                              std::string_view query) {
  return {
    .name = std::string{query},
    .prepare =
      [&executor, query = std::string{query}](irs::QueryMemory& memory,
                                              const irs::SegmentView& segment) {
        auto filter = executor.ParseFilter(query, false);
        SDB_ASSERT(filter);
        return filter->PrepareSegment(segment, {.memory = memory});
      },
  };
}

template<typename Body>
void ForEachCombination(const tests::Reader& reader,
                        const std::vector<IteratorFactory>& factories,
                        std::span<const irs::doc_id_t> window_sizes,
                        Body&& body) {
  size_t segment_idx = 0;
  for (const auto& segment : reader) {
    SCOPED_TRACE(testing::Message() << "segment=" << segment_idx);
    const auto max_doc =
      static_cast<irs::doc_id_t>(segment.Docs() + irs::doc_limits::min());

    for (const auto& factory : factories) {
      SCOPED_TRACE(testing::Message() << "query=\"" << factory.name << "\"");

      for (auto window_size : window_sizes) {
        SCOPED_TRACE(testing::Message() << "window_size=" << window_size);
        body(reader, segment, factory, max_doc, window_size);
      }
    }
    ++segment_idx;
  }
}

void TestAdvanceVsFillBlock(const tests::Reader& reader,
                            const std::vector<IteratorFactory>& factories,
                            std::span<const irs::doc_id_t> window_sizes) {
  ForEachCombination(
    reader, factories, window_sizes,
    [](const auto& /*reader*/, const auto& segment, const auto& factory,
       auto max_doc, auto window_size) {
      irs::QueryMemory query_memory{TestAlloc().Budget()};
      irs::PlanMemory plan_memory{TestAlloc().Budget()};
      auto query = factory.prepare(query_memory, segment);
      ASSERT_NE(nullptr, query);
      auto lead = query->PlanLead({.memory = plan_memory});
      ASSERT_NE(nullptr, lead);
      tests::LeadCursor reference_iter{std::move(lead)};
      auto fill =
        query->PlanFill({.memory = plan_memory}, irs::ScoreMergeType::Noop);
      ASSERT_NE(nullptr, fill);
      auto count = query->PlanCount({.memory = plan_memory});
      ASSERT_NE(nullptr, count);
      WindowFiller filler{std::move(fill)};

      reference_iter.Next();

      auto total =
        CompareWindowByWindow(reference_iter, filler, max_doc, window_size);

      EXPECT_GT(total, 0u) << "query should have matches";
      EXPECT_EQ(total,
                count->Run(irs::doc_limits::min(), irs::doc_limits::eof()))
        << "total docs vs count mismatch";
    });
}

void TestAdvanceVsEmitDocs(const tests::Reader& reader,
                           const std::vector<IteratorFactory>& factories,
                           std::span<const irs::doc_id_t> window_sizes) {
  ForEachCombination(
    reader, factories, window_sizes,
    [](const auto& /*reader*/, const auto& segment, const auto& factory,
       auto /*max_doc*/, auto window_size) {
      irs::QueryMemory query_memory{TestAlloc().Budget()};
      irs::PlanMemory plan_memory{TestAlloc().Budget()};
      auto query = factory.prepare(query_memory, segment);
      ASSERT_NE(nullptr, query);
      auto lead = query->PlanLead({.memory = plan_memory});
      ASSERT_NE(nullptr, lead);
      tests::LeadCursor reference_iter{std::move(lead)};
      auto emit = query->PlanDocs({.memory = plan_memory});
      ASSERT_NE(nullptr, emit);
      auto count = query->PlanCount({.memory = plan_memory});
      ASSERT_NE(nullptr, count);

      const auto capacity = std::max<uint32_t>(
        static_cast<uint32_t>(window_size), irs::doc_limits::kMinCapacity);
      auto total = CompareEmitDocs(reference_iter, *emit, capacity,
                                   static_cast<irs::doc_id_t>(segment.Docs()));

      EXPECT_GT(total, 0u) << "query should have matches";
      EXPECT_EQ(total,
                count->Run(irs::doc_limits::min(), irs::doc_limits::eof()))
        << "total docs vs count mismatch";
    });
}

void TestSeekVsFillBlock(const tests::Reader& reader,
                         const std::vector<IteratorFactory>& factories,
                         std::span<const irs::doc_id_t> window_sizes) {
  ForEachCombination(reader, factories, window_sizes,
                     [](const auto& /*reader*/, const auto& segment,
                        const auto& factory, auto max_doc, auto window_size) {
                       irs::QueryMemory query_memory{TestAlloc().Budget()};
                       irs::PlanMemory plan_memory{TestAlloc().Budget()};
                       auto query = factory.prepare(query_memory, segment);
                       ASSERT_NE(nullptr, query);
                       auto lead = query->PlanLead({.memory = plan_memory});
                       ASSERT_NE(nullptr, lead);
                       tests::LeadCursor reference_iter{std::move(lead)};
                       auto fill = query->PlanFill({.memory = plan_memory},
                                                   irs::ScoreMergeType::Noop);
                       ASSERT_NE(nullptr, fill);
                       WindowFiller filler{std::move(fill)};

                       CompareWindowByWindow(reference_iter, filler, max_doc,
                                             window_size, SeekToWindow());
                     });
}

void TestInterleavedSeekFillBlock(const tests::Reader& reader,
                                  const std::vector<IteratorFactory>& factories,
                                  std::span<const irs::doc_id_t> window_sizes) {
  ForEachCombination(
    reader, factories, window_sizes,
    [](const auto& /*reader*/, const auto& segment, const auto& factory,
       auto max_doc, auto window_size) {
      irs::QueryMemory query_memory{TestAlloc().Budget()};
      irs::PlanMemory plan_memory{TestAlloc().Budget()};
      auto query = factory.prepare(query_memory, segment);
      ASSERT_NE(nullptr, query);
      auto lead = query->PlanLead({.memory = plan_memory});
      ASSERT_NE(nullptr, lead);
      tests::LeadCursor reference_iter{std::move(lead)};
      auto fill =
        query->PlanFill({.memory = plan_memory}, irs::ScoreMergeType::Noop);
      ASSERT_NE(nullptr, fill);
      WindowFiller filler{std::move(fill)};

      reference_iter.Next();

      BeforeWindowFunc noop;
      CompareWindowByWindow(reference_iter, filler, max_doc, window_size,
                            Cycle({noop, SeekToWindow()}, 2));
    });
}

void TestAdvanceSkipFillBlock(const tests::Reader& reader,
                              const std::vector<IteratorFactory>& factories,
                              std::span<const irs::doc_id_t> window_sizes,
                              std::span<const size_t> skip_counts) {
  ForEachCombination(
    reader, factories, window_sizes,
    [&skip_counts](const auto& /*reader*/, const auto& segment,
                   const auto& factory, auto max_doc, auto window_size) {
      for (auto skip : skip_counts) {
        SCOPED_TRACE(testing::Message() << "advance_skip=" << skip);

        irs::QueryMemory query_memory{TestAlloc().Budget()};
        irs::PlanMemory plan_memory{TestAlloc().Budget()};
        auto query = factory.prepare(query_memory, segment);
        ASSERT_NE(nullptr, query);
        auto lead = query->PlanLead({.memory = plan_memory});
        ASSERT_NE(nullptr, lead);
        tests::LeadCursor reference_iter{std::move(lead)};
        auto fill =
          query->PlanFill({.memory = plan_memory}, irs::ScoreMergeType::Noop);
        ASSERT_NE(nullptr, fill);
        WindowFiller filler{std::move(fill)};

        reference_iter.Next();

        CompareWindowByWindow(reference_iter, filler, max_doc, window_size,
                              AdvanceSkip(skip));
      }
    });
}

void TestSeekSkipFillBlock(const tests::Reader& reader,
                           const std::vector<IteratorFactory>& factories,
                           std::span<const irs::doc_id_t> window_sizes,
                           std::span<const irs::doc_id_t> skip_deltas) {
  ForEachCombination(
    reader, factories, window_sizes,
    [&skip_deltas](const auto& /*reader*/, const auto& segment,
                   const auto& factory, auto max_doc, auto window_size) {
      for (auto delta : skip_deltas) {
        SCOPED_TRACE(testing::Message() << "seek_skip=" << delta);

        irs::QueryMemory query_memory{TestAlloc().Budget()};
        irs::PlanMemory plan_memory{TestAlloc().Budget()};
        auto query = factory.prepare(query_memory, segment);
        ASSERT_NE(nullptr, query);
        auto lead = query->PlanLead({.memory = plan_memory});
        ASSERT_NE(nullptr, lead);
        tests::LeadCursor reference_iter{std::move(lead)};
        auto fill =
          query->PlanFill({.memory = plan_memory}, irs::ScoreMergeType::Noop);
        ASSERT_NE(nullptr, fill);
        WindowFiller filler{std::move(fill)};

        reference_iter.Next();

        CompareWindowByWindow(reference_iter, filler, max_doc, window_size,
                              SeekSkip(delta));
      }
    });
}

enum class ResultType {
  Raw,
  Hash,
};

struct QueryResult {
  std::string query;
  uint64_t count{0};
  uint64_t top_100{0};
  ResultType result_type{ResultType::Raw};
  std::vector<std::string> top_100_result;
  std::vector<std::string> top_100_count_result;
};

struct ParsedQuery {
  std::string query;
  std::vector<std::string> tags;
};

constexpr std::string_view kSkipTopK = "skip:topk";

bool SlurpGzipFile(const char* path, std::string& result) {
  const gzFile file = gzopen(path, "rb");
  if (!file) {
    return false;
  }
  absl::Cleanup guard = [file] { gzclose(file); };
  char buffer[8192];
  int n = 0;
  while ((n = gzread(file, buffer, sizeof(buffer))) > 0) {
    result.append(buffer, static_cast<size_t>(n));
  }
  return n == 0;
}

std::string HashIds(const std::vector<std::string>& ids) {
  const std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context{
    EVP_MD_CTX_new(), &EVP_MD_CTX_free};
  EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr);
  for (const auto& id : ids) {
    EVP_DigestUpdate(context.get(), id.data(), id.size());
    EVP_DigestUpdate(context.get(), "\n", 1);
  }
  unsigned char hash[EVP_MAX_MD_SIZE];
  unsigned int size = 0;
  EVP_DigestFinal_ex(context.get(), hash, &size);
  return absl::BytesToHexString({reinterpret_cast<const char*>(hash), size});
}

void HashIdsInPlace(std::vector<std::string>& ids) {
  if (!ids.empty()) {
    ids = {HashIds(ids)};
  }
}

void HashResults(std::vector<QueryResult>& results) {
  for (auto& r : results) {
    if (r.result_type == ResultType::Hash) {
      continue;
    }
    HashIdsInPlace(r.top_100_result);
    HashIdsInPlace(r.top_100_count_result);
    r.result_type = ResultType::Hash;
  }
}

std::string SerializeResults(const std::vector<QueryResult>& results) {
  // Drive the templated reflection-based writer through `sdb::utils::JsonSink`
  // (sdb::utils::JsonBuilder), emitting JSON text directly without an
  // intermediate builder + slice round-trip.
  sdb::utils::JsonBuilder sb(1024);
  {
    sdb::utils::JsonSink sink{sb};
    irs::utils::WriteObject(sink, results);
  }
  return std::string{sb.View()};
}

std::vector<QueryResult> DeserializeResults(std::string_view json_str) {
  // Mirror SerializeResults' simdjson path on the read side: parse JSON via
  // simdjson::ondemand and feed it through `sdb::utils::JsonSource` + the
  // reflection reader.
  simdjson::padded_string padded{json_str};
  simdjson::ondemand::parser parser;
  simdjson::ondemand::document doc;
  auto err = parser.iterate(padded).get(doc);
  if (err != simdjson::SUCCESS) {
    return {};
  }
  std::vector<QueryResult> results;
  sdb::utils::JsonSource source{doc};
  irs::utils::ReadObject(source, results);
  return results;
}

std::vector<ParsedQuery> LoadQueries(const std::filesystem::path& path) {
  std::vector<ParsedQuery> queries;
  std::ifstream file{path};
  std::string line;
  simdjson::ondemand::parser parser;
  while (std::getline(file, line)) {
    if (line.empty()) {
      continue;
    }
    simdjson::padded_string padded{line};
    auto doc{parser.iterate(padded)};
    ParsedQuery q;
    q.query = std::string{std::string_view{doc["query"]}};
    if (q.query.empty()) {
      ADD_FAILURE() << "Empty query at line " << queries.size();
      continue;
    }
    for (auto tag : doc["tags"].get_array()) {
      q.tags.emplace_back(std::string_view{tag});
    }
    queries.push_back(std::move(q));
  }
  return queries;
}

struct StoredIdBatchHandler : bench::IBatchHandler {
  bench::Document doc;
  std::string token;
  irs::tests::StringField bucket{.field_name = "bucket", .id = kBucketId};

  void operator()(const bench::Batch& batch,
                  irs::SegmentSession& ctx) override {
    for (const auto& item : batch.Docs()) {
      doc.Fill(item);
      auto trx = ctx.Insert();
      ::tests::InsertField(trx, doc.fields[0]);
      irs::tests::StoreFieldAt(*trx.Columns(), kIdId, trx.DocId(),
                               doc.fields[0]);
      ::tests::InsertField(trx, doc.fields[1]);
      if (gBucketField) {
        token = BucketToken(BucketAt(doc.fields[0].text, gDocPosition++));
        bucket.value = token;
        ::tests::InsertField(trx, bucket);
      }
    }
  }
};

void BuildIndex(const std::string& corpus_path,
                const std::filesystem::path& index_dir,
                const bench::BenchConfig& config,
                std::unique_ptr<bench::IndexBuilder>& out) {
  bench::IndexBuilderOptions builder_options{
    .batch_size = 100000,
    .indexer_threads = 1,
    .compaction_interval_ms = 5000,
    .compaction_threads = 0,
    .compact_all = gSegmentDocs == 0,
    .segment_docs_max = gSegmentDocs,
  };

  out = std::make_unique<bench::IndexBuilder>(index_dir.string(),
                                              builder_options, config);

  bench::LineSource file{corpus_path};
  ASSERT_TRUE(file.Ok()) << "Cannot open corpus: " << corpus_path;

  out->IndexFrom(file, [] -> std::unique_ptr<bench::IBatchHandler> {
    return std::make_unique<StoredIdBatchHandler>();
  });
}

std::vector<std::string> BuildDocIdMap(const tests::Reader& reader) {
  std::vector<std::string> id_map(reader.Docs());
  uint64_t base = 0;
  for (auto& segment : reader) {
    const auto* column = segment.Column(kIdId);
    EXPECT_NE(column, nullptr) << "'id' column not found";
    if (!column) {
      return {};
    }

    irs::tests::VisitBlobColumn(
      segment.Base().Reader(), *column,
      [&](irs::doc_id_t doc, irs::bytes_view payload) {
        auto idx = base + doc - irs::doc_limits::min();
        EXPECT_LT(idx, id_map.size()) << "doc_id out of range";
        id_map[idx] = irs::ToString<std::string>(payload.data());
        return true;
      });
    base += segment.Docs();
  }
  return id_map;
}

std::vector<QueryResult> ExecuteAllQueries(
  bench::Executor& executor, const std::vector<ParsedQuery>& queries,
  const std::vector<std::string>& id_map, bool include_scores) {
  constexpr size_t kTopK = 100;

  auto collect_ids = [&](std::string_view label, std::span<irs::ScoreDoc> hits,
                         std::vector<std::string>& out) {
    absl::c_sort(hits, [](const irs::ScoreDoc& a, const irs::ScoreDoc& b) {
      return std::tie(b.score, a.doc) < std::tie(a.score, b.doc);
    });
    for (const auto& [score, doc_id, segment_idx] : hits) {
      auto idx = doc_id - irs::doc_limits::min();
      if (idx >= id_map.size()) {
        ADD_FAILURE() << label << " doc_id=" << doc_id << " score=" << score
                      << " out of range";
        continue;
      }
      if (include_scores) {
        out.emplace_back(absl::StrCat(id_map[idx], " ", score));
      } else {
        out.emplace_back(id_map[idx]);
      }
    }
  };

  std::vector<QueryResult> results;
  results.reserve(queries.size());

  for (size_t i = 0; i < queries.size(); ++i) {
    const auto& q = queries[i];
    SCOPED_TRACE(testing::Message()
                 << "query[" << i << "] \"" << q.query << "\"");
    QueryResult r;
    r.query = q.query;
    r.result_type = ResultType::Raw;
    r.count = executor.ExecuteCount(q.query);
    EXPECT_GT(r.count, 0) << "COUNT returned 0";
    if (absl::c_linear_search(q.tags, kSkipTopK)) {
      results.emplace_back(std::move(r));
      continue;
    }
    r.top_100 = executor.ExecuteTopK(kTopK, q.query);
    SCOPED_TRACE(testing::Message()
                 << "count=" << r.count << " top_100=" << r.top_100
                 << " results=" << executor.GetResults().size());
    collect_ids("TOP_100", executor.GetResults(), r.top_100_result);

    auto top_100_count = executor.ExecuteTopKWithCount(kTopK, q.query);
    EXPECT_EQ(r.count, top_100_count) << "TOP_100_COUNT differs from COUNT";
    SCOPED_TRACE(testing::Message()
                 << "top_100_count=" << top_100_count
                 << " results=" << executor.GetResults().size());
    collect_ids("TOP_100_COUNT", executor.GetResults(), r.top_100_count_result);

    results.emplace_back(std::move(r));
  }
  return results;
}

double gWarmupSeconds = 60.0;

template<typename Segment>
uint64_t MaskBytes(const Segment& segment) {
  const auto* mask = segment.Deleted();
  if (mask == nullptr) {
    return 0;
  }
  if constexpr (requires { mask->ByteSize(); }) {
    return mask->ByteSize();
  } else {
    return mask->capacity() * (sizeof(irs::doc_id_t) + 1);
  }
}

enum class BenchMode : uint8_t {
  Count,
  TopK,
  TopKWithCount,
};

constexpr std::string_view kModeNames[] = {"count", "top_100", "top_100_count"};

std::vector<BenchMode> gModes{BenchMode::Count, BenchMode::TopK,
                              BenchMode::TopKWithCount};

std::vector<BenchMode> ParseModes(std::string_view spec) {
  std::vector<BenchMode> out;
  for (const auto part : absl::StrSplit(spec, ',', absl::SkipEmpty())) {
    for (size_t i = 0; i != std::size(kModeNames); ++i) {
      if (part == kModeNames[i]) {
        out.push_back(static_cast<BenchMode>(i));
      }
    }
  }
  return out;
}

size_t RunOne(bench::Executor& executor, BenchMode mode,
              std::string_view query) {
  switch (mode) {
    case BenchMode::Count:
      return executor.ExecuteCount(query);
    case BenchMode::TopK:
      return executor.ExecuteTopK(100, query);
    case BenchMode::TopKWithCount:
      return executor.ExecuteTopKWithCount(100, query);
  }
  return 0;
}

double Mean(std::span<const double> values) {
  if (values.empty()) {
    return 0.0;
  }
  return absl::c_accumulate(values, 0.0) / static_cast<double>(values.size());
}

std::vector<double> TimeQueries(bench::Executor& executor, BenchMode mode,
                                const std::vector<ParsedQuery>& queries,
                                std::span<const size_t> selected, size_t runs,
                                uint64_t& hits) {
  std::vector<std::vector<double>> samples(selected.size());
  std::vector<std::pair<uint32_t, uint32_t>> order;
  order.reserve(selected.size() * runs);
  for (uint32_t run = 0; run != runs; ++run) {
    for (uint32_t at = 0; at != selected.size(); ++at) {
      order.emplace_back(at, run);
    }
  }
  std::mt19937_64 rng{42};
  std::shuffle(order.begin(), order.end(), rng);

  uint64_t total = 0;
  for (const auto& [at, run] : order) {
    const auto& query = queries[selected[at]].query;
    const auto start = std::chrono::steady_clock::now();
    total += RunOne(executor, mode, query);
    const auto stop = std::chrono::steady_clock::now();
    samples[at].push_back(
      std::chrono::duration<double, std::milli>(stop - start).count());
  }
  hits = total;

  std::vector<double> means;
  means.reserve(selected.size());
  for (const auto& sample : samples) {
    means.push_back(Mean(sample));
  }
  return means;
}

void WarmUp(bench::Executor& executor, const std::vector<ParsedQuery>& queries,
            double seconds) {
  volatile uint64_t sink = 0;
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::duration<double>(seconds);
  do {
    for (const auto& q : queries) {
      sink += executor.ExecuteCount(q.query);
      if (std::chrono::steady_clock::now() >= deadline) {
        return;
      }
    }
  } while (std::chrono::steady_clock::now() < deadline);
}

void DeleteBuckets(bench::IndexBuilder& builder, size_t from, size_t to) {
  const auto reader = builder.GetReader();
  irs::DocRemovalBuilder removal;
  for (uint32_t index = 0; index != reader.size(); ++index) {
    const auto* field = reader[index].Field(kBucketId);
    if (!field) {
      continue;
    }
    for (auto bucket = from; bucket != to; ++bucket) {
      const auto token = BucketToken(bucket);
      field->ReadDocs(irs::ViewCast<irs::byte_type>(std::string_view{token}),
                      [&](irs::doc_id_t doc) {
                        removal.Add(index, doc);
                        return true;
                      });
    }
  }
  builder.Remove(*std::move(removal).Finish(reader));
}

std::vector<size_t> ParseRatios(std::string_view spec) {
  std::vector<size_t> out;
  for (const auto part : absl::StrSplit(spec, ',', absl::SkipEmpty())) {
    size_t value = 0;
    if (absl::SimpleAtoi(part, &value) && value > 0 && value < gBucketCount) {
      out.push_back(value);
    }
  }
  absl::c_sort(out);
  out.erase(std::unique(out.begin(), out.end()), out.end());
  return out;
}

constexpr std::string_view kQueries[] = {
  // term
  "the",
  "university",
  "washington",
  "summit",
  // conjunction
  "+griffith +observatory",
  "+plus +size +clothing",
  // phrase
  "\"griffith observatory\"",
  "\"french culinary institute\"",
  // union (disjunction)
  "bowel obstruction",
  "wisconsin attorney general",
  // negation
  "+the english -restoration",
};
constexpr irs::doc_id_t kWindowSizes[] = {64, 128, 256, 4096};
constexpr size_t kAdvanceSkips[] = {1, 5, 128};
constexpr irs::doc_id_t kSeekSkips[] = {10, 100, 1000};

struct ScoredPrepare {
  irs::Filter::ptr filter;
  irs::StatsArena stats{TestBudget()};
  irs::QueryMemory memory{TestAlloc().Budget()};
  std::optional<irs::PreparedCollector> collector;
  std::vector<irs::QueryBuilder::ptr> queries;

  ScoredPrepare(bench::Executor& executor, std::string_view query,
                const irs::Scorer& scorer, const tests::Reader& reader)
    : filter{executor.ParseFilter(query, true)} {
    SDB_ASSERT(filter);
    collector.emplace(*filter, scorer, stats, 1);
    queries.reserve(reader.size());
    for (const auto& sub : reader) {
      queries.emplace_back(filter->PrepareSegment(
        sub, {.memory = memory, .collector = collector->Get()}));
    }
    collector->Finish();
  }
};

std::vector<irs::doc_id_t> WindowBounds(irs::doc_id_t max_doc,
                                        irs::doc_id_t window) {
  std::vector<irs::doc_id_t> bounds;
  for (auto at = irs::doc_limits::min(); at < max_doc; at += window) {
    bounds.push_back(at);
  }
  bounds.push_back(max_doc);
  return bounds;
}

void TestCountRangeMatchesWhole(const tests::Reader& reader,
                                const std::vector<IteratorFactory>& factories,
                                std::span<const irs::doc_id_t> window_sizes) {
  ForEachCombination(
    reader, factories, window_sizes,
    [](const auto& /*reader*/, const auto& segment, const auto& factory,
       auto max_doc, auto window) {
      irs::QueryMemory query_memory{TestAlloc().Budget()};
      irs::PlanMemory plan_memory{TestAlloc().Budget()};
      auto query = factory.prepare(query_memory, segment);
      ASSERT_NE(nullptr, query);
      auto whole_plan = query->PlanCount({.memory = plan_memory});
      ASSERT_NE(nullptr, whole_plan);
      const auto whole =
        whole_plan->Run(irs::doc_limits::min(), irs::doc_limits::eof());

      auto split_plan = query->PlanCount({.memory = plan_memory});
      ASSERT_NE(nullptr, split_plan);
      uint64_t parts = 0;
      const auto bounds = WindowBounds(max_doc, window);
      for (size_t i = 1; i != bounds.size(); ++i) {
        parts += split_plan->Run(bounds[i - 1], bounds[i]);
      }
      EXPECT_EQ(whole, parts);
    });
}

void TestDocsRangeMatchesWhole(const tests::Reader& reader,
                               const std::vector<IteratorFactory>& factories,
                               std::span<const irs::doc_id_t> window_sizes) {
  ForEachCombination(
    reader, factories, window_sizes,
    [](const auto& /*reader*/, const auto& segment, const auto& factory,
       auto max_doc, auto window) {
      irs::QueryMemory query_memory{TestAlloc().Budget()};
      irs::PlanMemory plan_memory{TestAlloc().Budget()};
      auto query = factory.prepare(query_memory, segment);
      ASSERT_NE(nullptr, query);
      const auto span = static_cast<size_t>(max_doc - irs::doc_limits::min()) +
                        irs::doc_limits::kDocsSlack;

      std::vector<irs::doc_id_t> whole(span);
      auto whole_plan = query->PlanDocs({.memory = plan_memory});
      ASSERT_NE(nullptr, whole_plan);
      whole.resize(
        whole_plan->Run(irs::doc_limits::min(), max_doc, whole.data()));

      std::vector<irs::doc_id_t> parts;
      std::vector<irs::doc_id_t> buf(static_cast<size_t>(window) +
                                     irs::doc_limits::kDocsSlack);
      auto split_plan = query->PlanDocs({.memory = plan_memory});
      ASSERT_NE(nullptr, split_plan);
      const auto bounds = WindowBounds(max_doc, window);
      for (size_t i = 1; i != bounds.size(); ++i) {
        const auto n = split_plan->Run(bounds[i - 1], bounds[i], buf.data());
        ASSERT_LE(n, bounds[i] - bounds[i - 1]);
        for (uint32_t d = 0; d != n; ++d) {
          EXPECT_GE(buf[d], bounds[i - 1]);
          EXPECT_LT(buf[d], bounds[i]);
        }
        parts.insert(parts.end(), buf.begin(), buf.begin() + n);
      }
      EXPECT_EQ(whole, parts);
    });
}

void TestHitsRangeMatchesWhole(const tests::Reader& reader,
                               const std::vector<IteratorFactory>& factories,
                               std::span<const irs::doc_id_t> window_sizes,
                               bench::Executor& executor,
                               const irs::Scorer& scorer) {
  for (const auto& factory : factories) {
    SCOPED_TRACE(testing::Message() << "query=\"" << factory.name << "\"");
    ScoredPrepare prepared{executor, factory.name, scorer, reader};

    size_t segment_idx = 0;
    for (const auto& segment : reader) {
      SCOPED_TRACE(testing::Message() << "segment=" << segment_idx);
      const auto& query = prepared.queries[segment_idx++];
      if (!query) {
        continue;
      }
      const auto max_doc =
        static_cast<irs::doc_id_t>(segment.Docs() + irs::doc_limits::min());
      const auto span = static_cast<size_t>(max_doc - irs::doc_limits::min()) +
                        irs::doc_limits::kScoresSlack;

      irs::PlanMemory plan_memory{TestAlloc().Budget()};
      TestFetcher whole_fetcher;
      auto whole_plan = query->PlanScored(
        {.memory = plan_memory, .scorer = scorer, .fetcher = whole_fetcher});
      if (!whole_plan) {
        continue;
      }
      std::vector<irs::doc_id_t> whole_docs(span);
      std::vector<irs::score_t> whole_scores(span);
      whole_docs.resize(whole_plan->Run(irs::doc_limits::min(), max_doc,
                                        whole_docs.data(),
                                        whole_scores.data()));
      whole_scores.resize(whole_docs.size());

      for (auto window : window_sizes) {
        SCOPED_TRACE(testing::Message() << "window_size=" << window);
        TestFetcher fetcher;
        auto split_plan = query->PlanScored(
          {.memory = plan_memory, .scorer = scorer, .fetcher = fetcher});
        ASSERT_NE(nullptr, split_plan);
        std::vector<irs::doc_id_t> docs;
        std::vector<irs::score_t> scores;
        std::vector<irs::doc_id_t> doc_buf(static_cast<size_t>(window) +
                                           irs::doc_limits::kDocsSlack);
        std::vector<irs::score_t> score_buf(static_cast<size_t>(window) +
                                            irs::doc_limits::kScoresSlack);
        const auto bounds = WindowBounds(max_doc, window);
        for (size_t i = 1; i != bounds.size(); ++i) {
          const auto n = split_plan->Run(bounds[i - 1], bounds[i],
                                         doc_buf.data(), score_buf.data());
          ASSERT_LE(n, bounds[i] - bounds[i - 1]);
          for (uint32_t d = 0; d != n; ++d) {
            EXPECT_GE(doc_buf[d], bounds[i - 1]);
            EXPECT_LT(doc_buf[d], bounds[i]);
          }
          docs.insert(docs.end(), doc_buf.begin(), doc_buf.begin() + n);
          scores.insert(scores.end(), score_buf.begin(), score_buf.begin() + n);
        }
        EXPECT_EQ(whole_docs, docs);
        ASSERT_EQ(whole_scores.size(), scores.size());
        for (size_t i = 0; i != scores.size(); ++i) {
          EXPECT_FLOAT_EQ(whole_scores[i], scores[i])
            << "score[" << i << "] doc=" << docs[i];
        }
      }
    }
  }
}

void TestTopRangeMatchesWhole(const tests::Reader& reader,
                              const std::vector<IteratorFactory>& factories,
                              std::span<const irs::doc_id_t> window_sizes,
                              bench::Executor& executor,
                              const irs::Scorer& scorer) {
  constexpr size_t kTopK = 100;
  const auto drain = [](std::span<irs::ScoreDoc> hits, size_t accepted) {
    std::vector<irs::ScoreDoc> out{hits.begin(), hits.begin() + accepted};
    absl::c_sort(out, [](const irs::ScoreDoc& a, const irs::ScoreDoc& b) {
      return a.doc < b.doc;
    });
    return out;
  };

  for (const auto& factory : factories) {
    SCOPED_TRACE(testing::Message() << "query=\"" << factory.name << "\"");
    ScoredPrepare prepared{executor, factory.name, scorer, reader};

    size_t segment_idx = 0;
    for (const auto& segment : reader) {
      SCOPED_TRACE(testing::Message() << "segment=" << segment_idx);
      const auto& query = prepared.queries[segment_idx++];
      if (!query) {
        continue;
      }
      const auto max_doc =
        static_cast<irs::doc_id_t>(segment.Docs() + irs::doc_limits::min());

      irs::PlanMemory plan_memory{TestAlloc().Budget()};
      TestFetcher whole_fetcher;
      auto whole_plan = query->PlanTop({.memory = plan_memory,
                                        .scorer = scorer,
                                        .fetcher = whole_fetcher,
                                        .prune = false,
                                        .k = kTopK});
      if (!whole_plan) {
        continue;
      }
      std::vector<irs::ScoreDoc> whole_hits(kTopK);
      std::atomic<irs::score_t> whole_threshold{
        std::numeric_limits<irs::score_t>::lowest()};
      irs::LoserScoreCollector whole_collector{whole_threshold, whole_hits,
                                               TestAlloc()};
      whole_plan->Run(irs::doc_limits::min(), max_doc, whole_collector);
      const auto whole_total = whole_collector.TotalMatches();
      const auto whole = drain(whole_hits, whole_collector.AcceptedCount());

      for (auto window : window_sizes) {
        SCOPED_TRACE(testing::Message() << "window_size=" << window);
        std::vector<irs::ScoreDoc> hits(kTopK);
        std::atomic<irs::score_t> threshold{
          std::numeric_limits<irs::score_t>::lowest()};
        irs::LoserScoreCollector collector{threshold, hits, TestAlloc()};
        const auto bounds = WindowBounds(max_doc, window);
        for (size_t i = 1; i != bounds.size(); ++i) {
          irs::PlanMemory split_memory{TestAlloc().Budget()};
          TestFetcher fetcher;
          auto split_plan = query->PlanTop({.memory = split_memory,
                                            .scorer = scorer,
                                            .fetcher = fetcher,
                                            .prune = false,
                                            .k = kTopK});
          ASSERT_NE(nullptr, split_plan);
          split_plan->Run(bounds[i - 1], bounds[i], collector);
        }
        EXPECT_EQ(whole_total, collector.TotalMatches());
        const auto split = drain(hits, collector.AcceptedCount());
        ASSERT_EQ(whole.size(), split.size());
        for (size_t i = 0; i != split.size(); ++i) {
          EXPECT_EQ(whole[i].doc, split[i].doc) << "hit=" << i;
          EXPECT_FLOAT_EQ(whole[i].score, split[i].score) << "hit=" << i;
        }
      }
    }
  }
}

std::vector<IteratorFactory> MakeFactories(bench::Executor& executor) {
  std::vector<IteratorFactory> factories;
  factories.reserve(std::size(kQueries));
  for (auto query : kQueries) {
    factories.push_back(QueryIterator(executor, query));
  }
  return factories;
}

}  // namespace

class LoadTest : public TestBase {
 protected:
  enum class Mode {
    Validate,
    GenerateHash,
    GenerateJson,
  };

  static void SetUpTestSuite() {
    if (const char* v = std::getenv("CORPUS_PATH"); v != nullptr) {
      gCorpusPath = v;
    } else {
      GTEST_SKIP() << "CORPUS_PATH not set";
    }
    if (const char* gen = std::getenv("GENERATE_REFERENCE"); gen != nullptr) {
      gMode = std::string_view{gen} == "json" ? Mode::GenerateJson
                                              : Mode::GenerateHash;
    }
    if (const char* gzip = std::getenv("GENERATE_GZIP"); gzip != nullptr) {
      gGzip = std::string_view{gzip} != "0";
    }
    if (const char* scale = std::getenv("DELETE_BENCH_SCALE");
        scale != nullptr) {
      gBucketCount = static_cast<size_t>(std::stoul(scale));
      ASSERT_GT(gBucketCount, 0U) << "DELETE_BENCH_SCALE";
    }
    if (const char* ratios = std::getenv("DELETE_BENCH_RATIOS");
        ratios != nullptr) {
      gDeleteRatios = ParseRatios(ratios);
      gBucketField = !gDeleteRatios.empty();
    }
    if (const char* runs = std::getenv("DELETE_BENCH_RUNS"); runs != nullptr) {
      size_t value = 0;
      if (absl::SimpleAtoi(runs, &value) && value != 0) {
        gDeleteRuns = value;
      }
    }
    if (const char* out = std::getenv("DELETE_BENCH_OUT"); out != nullptr) {
      gDeleteOut = out;
    }
    if (const char* w = std::getenv("DELETE_BENCH_WARMUP"); w != nullptr) {
      double value = 0;
      if (absl::SimpleAtod(w, &value) && value >= 0) {
        gWarmupSeconds = value;
      }
    }
    if (const char* m = std::getenv("DELETE_BENCH_MODES"); m != nullptr) {
      if (auto parsed = ParseModes(m); !parsed.empty()) {
        gModes = std::move(parsed);
      }
    }
    if (const char* p = std::getenv("DELETE_BENCH_PATTERN"); p != nullptr) {
      const std::string_view pattern{p};
      if (pattern == "clustered") {
        gDeletePattern = DeletePattern::Clustered;
      } else if (pattern == "range") {
        gDeletePattern = DeletePattern::Range;
      } else {
        ASSERT_EQ(pattern, "uniform") << "unknown DELETE_BENCH_PATTERN";
      }
    }
    if (const char* d = std::getenv("DELETE_BENCH_SEGMENT_DOCS");
        d != nullptr) {
      gSegmentDocs = static_cast<uint32_t>(std::stoul(d));
      ASSERT_LE(gSegmentDocs, 65535U) << "DELETE_BENCH_SEGMENT_DOCS";
    }
    if (const char* t = std::getenv("DELETE_BENCH_TAGS"); t != nullptr) {
      gTags = absl::StrSplit(t, ',', absl::SkipEmpty());
    }
    if (!std::filesystem::exists(gCorpusPath)) {
      GTEST_SKIP() << "Path does not exist: " << gCorpusPath;
    }
    if (gDeletePattern == DeletePattern::Range) {
      gCorpusDocs = CountLines(gCorpusPath);
      ASSERT_GT(gCorpusDocs, 0);
    }

    std::string index_dir;
    if (std::filesystem::is_directory(gCorpusPath.c_str())) {
      index_dir = gCorpusPath;
      gDropIndex = false;
      ASSERT_TRUE(gDeleteRatios.empty())
        << "DELETE_BENCH_RATIOS needs a corpus file, not a prebuilt index";
    } else {
      gIndexDir = test_results_dir() / "LoadTest_index";
      std::filesystem::create_directories(gIndexDir);
      BuildIndex(gCorpusPath, gIndexDir, gConfig, gBuilder);
      index_dir = gIndexDir.string();
      std::cout << absl::StrCat("Index directory: ", index_dir, "\n");
    }
    if (gDeleteRatios.empty()) {
      gBuilder.reset();
    }

    if (const char* drop_index = std::getenv("DROP_INDEX");
        drop_index != nullptr) {
      gDropIndex = std::string_view{drop_index} != "0";
    }

    gExecutor = std::make_unique<bench::Executor>(index_dir);
    const auto& reader = gExecutor->GetReader();
    ASSERT_GT(reader.size(), 0);
    gIdMap = BuildDocIdMap(reader);
  }

  static void TearDownTestSuite() {
    gExecutor.reset();
    gBuilder.reset();
    if (gDropIndex && !gIndexDir.empty()) {
      std::filesystem::remove_all(gIndexDir);
    }
  }

  void SetUp() override {
    TestBase::SetUp();
    _null_sink = std::fopen("/dev/null", "w");
    ASSERT_NE(nullptr, _null_sink);
  }

  void TearDown() override {
    if (gExecutor) {
      gExecutor->SetPrintSink(stderr);
    }
    if (_null_sink) {
      std::fclose(_null_sink);
      _null_sink = nullptr;
    }
    TestBase::TearDown();
  }

  void RunAndValidate(std::string_view name) {
    const auto res_dir = resource("iresearch-load") / name;
    const auto queries_path = res_dir / "queries.json";
    ASSERT_TRUE(std::filesystem::exists(queries_path))
      << "Queries file not found: " << queries_path;

    auto queries = LoadQueries(queries_path);
    ASSERT_FALSE(queries.empty()) << "No queries loaded from " << queries_path;

    auto results = ExecuteAllQueries(*gExecutor, queries, gIdMap,
                                     gMode == Mode::GenerateJson);
    ASSERT_FALSE(results.empty()) << "No query results produced";

    if (gMode == Mode::GenerateHash) {
      HashResults(results);
    }
    auto json_output = SerializeResults(results);

    if (gGzip) {
      std::filesystem::create_directories(res_dir);
      auto gz_path = (res_dir / "reference.json.gz").string();
      gzFile gz = gzopen(gz_path.c_str(), "wb");
      ASSERT_NE(gz, nullptr) << "Cannot write: " << gz_path;
      gzwrite(gz, json_output.data(), json_output.size());
      gzclose(gz);
      std::cout << absl::StrCat("Gzip written to \"", gz_path, "\"\n");
    }

    if (gMode != Mode::Validate) {
      std::filesystem::create_directories(res_dir);
      auto json_path = (res_dir / "reference.json").string();
      std::ofstream out{json_path};
      ASSERT_TRUE(out.is_open()) << "Cannot write: " << json_path;
      out << json_output;
      std::cout << absl::StrCat("JSON written to \"", json_path, "\" (",
                                results.size(), " queries)\n");
      return;
    }

    auto json_path = res_dir / "reference.json";
    std::string ref_str;
    auto gz_path = res_dir / "reference.json.gz";
    if (std::filesystem::exists(gz_path)) {
      ASSERT_TRUE(SlurpGzipFile(gz_path.c_str(), ref_str))
        << "Cannot read: " << gz_path;
    } else {
      auto raw_path = res_dir / "reference.json";
      ref_str = irs::ReadWhole<std::string>(duckdb::QueryContext{},
                                            *duckdb::FileSystem::CreateLocal(),
                                            raw_path.string());
    }
    auto expected = DeserializeResults(ref_str);

    ASSERT_EQ(results.size(), expected.size()) << "Query count mismatch";

    for (size_t i = 0; i < results.size(); ++i) {
      auto& a = results[i];
      auto& e = expected[i];

      ASSERT_EQ(a.query, e.query) << "Query text mismatch at index " << i;

      EXPECT_EQ(a.count, e.count)
        << "COUNT mismatch for query[" << i << "] \"" << a.query << "\"";

      EXPECT_EQ(a.top_100, e.top_100)
        << "TOP_100 mismatch for query[" << i << "] \"" << a.query << "\"";

      {
        auto pruned = a.top_100_result;
        auto exact = a.top_100_count_result;
        absl::c_sort(pruned);
        absl::c_sort(exact);
        EXPECT_EQ(pruned, exact)
          << "TOP_100 vs TOP_100_COUNT documents differ for query[" << i
          << "] \"" << a.query << "\"";
      }

      // Hash test results if reference is hashed; compare raw otherwise
      if (e.result_type == ResultType::Hash) {
        if (a.result_type == ResultType::Raw) {
          HashIdsInPlace(a.top_100_result);
          HashIdsInPlace(a.top_100_count_result);
        }
      }

      ASSERT_EQ(a.top_100_result.size(), e.top_100_result.size())
        << "TOP_100 id count mismatch for query[" << i << "] \"" << a.query
        << "\"";

      // Raw reference may include scores
      auto strip_score = [&](std::string_view s) -> std::string_view {
        if (e.result_type != ResultType::Raw) {
          return s;
        }
        auto pos = s.rfind(' ');
        return pos != std::string_view::npos ? s.substr(0, pos) : s;
      };

      for (size_t j = 0; j < a.top_100_result.size(); ++j) {
        auto expected_id = strip_score(e.top_100_result[j]);
        EXPECT_EQ(a.top_100_result[j], expected_id)
          << "TOP_100 id[" << j << "] mismatch for query[" << i << "] \""
          << a.query << "\"";
      }

      ASSERT_EQ(a.top_100_count_result.size(), e.top_100_count_result.size())
        << "TOP_100_COUNT id count mismatch for query[" << i << "] \""
        << a.query << "\"";

      for (size_t j = 0; j < a.top_100_count_result.size(); ++j) {
        auto expected_id = strip_score(e.top_100_count_result[j]);
        EXPECT_EQ(a.top_100_count_result[j], expected_id)
          << "TOP_100_COUNT id[" << j << "] mismatch for query[" << i << "] \""
          << a.query << "\"";
      }
    }
  }

  static inline bench::BenchConfig gConfig;
  static inline std::string gCorpusPath;
  static inline std::filesystem::path gIndexDir;
  static inline std::unique_ptr<bench::Executor> gExecutor;
  static inline std::vector<std::string> gIdMap;
  static inline Mode gMode = Mode::Validate;
  static inline bool gGzip = false;
  static inline bool gDropIndex = true;
  static inline std::unique_ptr<bench::IndexBuilder> gBuilder;
  static inline std::vector<size_t> gDeleteRatios;
  static inline size_t gDeleteRuns = 10;
  static inline std::string gDeleteOut = "delete_bench.csv";

  std::FILE* _null_sink = nullptr;
};

TEST_F(LoadTest, WikiSmall) {
  if (!gDeleteRatios.empty()) {
    GTEST_SKIP() << "index carries the delete-bench bucket field";
  }
  RunAndValidate("wiki_small");
}

TEST_F(LoadTest, DeleteRatioLatency) {
  if (gDeleteRatios.empty()) {
    GTEST_SKIP() << "DELETE_BENCH_RATIOS not set";
  }
  ASSERT_NE(gBuilder, nullptr);

  const auto queries_path =
    resource("iresearch-load") / "wiki_small" / "queries.json";
  ASSERT_TRUE(std::filesystem::exists(queries_path))
    << "Queries file not found: " << queries_path;
  const auto queries = LoadQueries(queries_path);
  ASSERT_FALSE(queries.empty());

  std::vector<size_t> all_idx;
  std::vector<size_t> topk_idx;
  all_idx.reserve(queries.size());
  topk_idx.reserve(queries.size());
  for (size_t i = 0; i != queries.size(); ++i) {
    if (!gTags.empty() && !absl::c_any_of(gTags, [&](const auto& tag) {
          return absl::c_linear_search(queries[i].tags, tag);
        })) {
      continue;
    }
    all_idx.push_back(i);
    if (!absl::c_linear_search(queries[i].tags, kSkipTopK)) {
      topk_idx.push_back(i);
    }
  }
  ASSERT_FALSE(topk_idx.empty());

  std::ofstream csv{gDeleteOut};
  ASSERT_TRUE(csv.is_open()) << "Cannot write: " << gDeleteOut;
  csv << "per_mille,mode,tag,queries,mean_ms,docs,live_docs,segments,"
         "mask_bytes,hits\n";

  std::vector<size_t> steps{0};
  steps.insert(steps.end(), gDeleteRatios.begin(), gDeleteRatios.end());

  size_t deleted_upto = 0;
  for (const auto per_mille : steps) {
    if (per_mille != 0) {
      const auto start = std::chrono::steady_clock::now();
      DeleteBuckets(*gBuilder, deleted_upto, per_mille);
      deleted_upto = per_mille;
      std::cout << absl::StrCat(
        "deleted up to ", per_mille, " per-mille in ",
        std::chrono::duration<double>(std::chrono::steady_clock::now() - start)
          .count(),
        " s\n");
    }

    gExecutor = std::make_unique<bench::Executor>(gBuilder->GetReader());
    gExecutor->SetPrintSink(_null_sink);
    const auto& reader = gExecutor->GetReader();
    ASSERT_GT(reader.size(), 0);

    uint64_t docs = 0;
    uint64_t live = 0;
    uint64_t mask_bytes = 0;
    for (const auto& segment : reader) {
      docs += segment.Docs();
      live += segment.LiveDocs();
      mask_bytes += MaskBytes(segment);
    }
    ASSERT_GT(docs, 0);
    const auto removed = (docs - live) * gBucketCount / docs;
    EXPECT_NEAR(static_cast<double>(removed), static_cast<double>(per_mille),
                5.0 * static_cast<double>(gBucketCount) / 1000.0)
      << "deleted fraction does not match the requested ratio";
    std::cout << absl::StrCat("per_mille=", per_mille, " docs=", docs,
                              " live=", live, " segments=", reader.size(),
                              " mask_bytes=", mask_bytes, "\n");

    WarmUp(*gExecutor, queries, gWarmupSeconds);

    for (const auto mode : gModes) {
      const auto& selected = mode == BenchMode::Count ? all_idx : topk_idx;
      uint64_t hits = 0;
      const auto means =
        TimeQueries(*gExecutor, mode, queries, selected, gDeleteRuns, hits);
      const auto name = kModeNames[static_cast<size_t>(mode)];

      auto emit = [&](std::string_view tag, const std::vector<double>& v) {
        csv << per_mille << ',' << name << ',' << tag << ',' << v.size() << ','
            << Mean(v) << ',' << docs << ',' << live << ',' << reader.size()
            << ',' << mask_bytes << ',' << hits << '\n';
      };
      emit("all", means);

      absl::flat_hash_map<std::string_view, std::vector<double>> by_tag;
      for (size_t at = 0; at != selected.size(); ++at) {
        for (const auto& tag : queries[selected[at]].tags) {
          if (!absl::StrContains(tag, ':')) {
            by_tag[tag].push_back(means[at]);
          }
        }
      }
      for (const auto& [tag, v] : by_tag) {
        emit(tag, v);
      }
      std::cout << absl::StrCat("  ", name, " mean=", Mean(means), " ms\n");
    }
    csv.flush();
  }
  std::cout << absl::StrCat("wrote ", gDeleteOut, "\n");
}

// Scores a document from first principles: the sum of the contributions of the
// query terms that document contains. Holds one iterator per term and seeks
// them forward, so a query costs `terms` iterators and nothing corpus-sized --
// "the" matches 4M documents and still only the documents under test are ever
// scored. Documents must be requested in ascending order per segment.
class TermScoreOracle {
 public:
  TermScoreOracle(std::span<const irs::SegmentView> reader,
                  const irs::Scorer& scorer, std::span<const std::string> terms,
                  size_t segment_idx, const irs::SegmentView& /*segment*/) {
    for (const auto& term : terms) {
      auto& t = _terms.emplace_back();
      *t.filter.mutable_field_id() = bench::kTextFieldId;
      t.filter.mutable_options()->term =
        irs::ViewCast<irs::byte_type>(std::string_view{term});
      t.prepared =
        std::make_unique<tests::PreparedFilter>(t.filter, reader, &scorer);
      t.it = t.prepared->ExecuteScored(segment_idx, t.fetcher);
      if (!t.it) {
        continue;
      }
      t.score = t.it->PrepareScore();
    }
  }

  irs::score_t ScoreOf(irs::doc_id_t doc) {
    irs::score_t total = 0;
    for (auto& t : _terms) {
      if (!t.it || irs::doc_limits::eof(t.it->Value())) {
        continue;
      }
      if (t.it->Value() < doc && t.it->Seek(doc) != doc) {
        continue;
      }
      if (t.it->Value() != doc) {
        continue;
      }
      t.fetcher.Fetch(doc);
      t.it->FetchScoreArgs(0);
      total += t.score.Score();
    }
    return total;
  }

 private:
  struct Term {
    irs::ByTerm filter{TestAccount()};
    std::unique_ptr<tests::PreparedFilter> prepared;
    TestFetcher fetcher;
    std::unique_ptr<tests::LeadCursor> it;
    irs::ScoreFunction score;
  };

  std::deque<Term> _terms;
};

// Every scored document must carry the sum of the contributions of the query
// terms it contains -- whatever the query's shape and however the engine
// reached it. Checked across query shapes (AND / OR / MUST+SHOULD / negated)
// and across the three retrieval modes, because they drive the iterators
// differently: TOP_100_COUNT walks every match, TOP_100 prunes, and the
// pruned path reaches a scored disjunction through `seek` rather than by
// advancing it -- the access path that scored documents with whatever score
// arguments happened to be fetched last.
TEST_F(LoadTest, ScoreAccuracyAcrossQueryShapes) {
  constexpr size_t kTopK = 100;

  const auto& reader = gExecutor->GetReader();
  auto scorer_ptr = irs::BM25::Make(TestAccount(), irs::BM25::Options{});
  ASSERT_TRUE(scorer_ptr);
  const auto& scorer = *scorer_ptr;

  auto queries =
    LoadQueries(resource("iresearch-load") / "wiki_small" / "queries.json");
  ASSERT_FALSE(queries.empty());

  // Terms that can contribute score: plain and `+`, never `-` (excluded
  // documents contribute nothing).
  const auto scoring_terms = [](std::string_view query) {
    std::vector<std::string> out;
    for (auto part : absl::StrSplit(query, ' ', absl::SkipEmpty())) {
      if (part.starts_with('-')) {
        continue;
      }
      part.remove_prefix(part.starts_with('+') ? 1 : 0);
      out.emplace_back(part);
    }
    return out;
  };

  // The oracle sums what each term of a plain disjunction contributes, so it
  // models nothing positional (a phrase), nothing that scores a chosen subset
  // of its terms (a minimum match), nothing weighted (a boost), and nothing
  // that stands for terms it cannot name (a wildcard, a fuzziness, an
  // interval function).
  const auto skippable = [](std::string_view q) {
    return q.find_first_of("\"()@*?~^[]{}<>/") != std::string_view::npos ||
           q.find("fn:") != std::string_view::npos;
  };

  size_t eligible_queries = 0;
  size_t checked_queries = 0;

  for (const auto& q : queries) {
    if (skippable(q.query)) {
      continue;
    }
    const auto terms = scoring_terms(q.query);
    if (terms.empty()) {
      continue;
    }
    ++eligible_queries;

    for (const bool pruned : {true, false}) {
      SCOPED_TRACE(testing::Message()
                   << "query=\"" << q.query
                   << "\" mode=" << (pruned ? "TOP_100" : "TOP_100_COUNT"));

      if (pruned) {
        gExecutor->ExecuteTopK(kTopK, q.query);
      } else {
        gExecutor->ExecuteTopKWithCount(kTopK, q.query);
      }

      // Group by segment and sort by doc: the oracle seeks forward only.
      // Every query in the set matches something, so an empty result is itself
      // a failure rather than a reason to check nothing.
      std::vector<irs::ScoreDoc> hits{gExecutor->GetResults().begin(),
                                      gExecutor->GetResults().end()};
      ASSERT_FALSE(hits.empty()) << "query returned no documents";
      absl::c_sort(hits, [](const irs::ScoreDoc& a, const irs::ScoreDoc& b) {
        return std::tie(a.segment_idx, a.doc) < std::tie(b.segment_idx, b.doc);
      });

      size_t segment_idx = 0;
      std::optional<TermScoreOracle> oracle;
      uint32_t oracle_segment = std::numeric_limits<uint32_t>::max();

      for (const auto& [score, doc, segment] : hits) {
        if (segment != oracle_segment) {
          segment_idx = 0;
          for (auto& sub : reader) {
            if (segment_idx == segment) {
              oracle.emplace(reader, scorer, terms, segment_idx, sub);
              break;
            }
            ++segment_idx;
          }
          oracle_segment = segment;
        }
        ASSERT_TRUE(oracle.has_value());

        const auto expected = oracle->ScoreOf(doc);
        EXPECT_FLOAT_EQ(score, expected)
          << "segment=" << segment << " doc=" << doc;
      }
      ++checked_queries;
    }
  }

  EXPECT_EQ(eligible_queries, 802);
  EXPECT_EQ(checked_queries, 802 * 2);
}

TEST_F(LoadTest, DisjunctionScoreAccuracy) {
  const auto& reader = gExecutor->GetReader();
  auto scorer_ptr = irs::BM25::Make(TestAccount(), irs::BM25::Options{});
  ASSERT_TRUE(scorer_ptr);
  const auto& scorer = *scorer_ptr;

  struct QueryCase {
    std::string_view query;
    std::vector<std::string_view> terms;
  };

  const QueryCase cases[] = {
    {"griffith observatory", {"griffith", "observatory"}},
    {"who dares wins", {"who", "dares", "wins"}},
    {"ellen degeneres show", {"ellen", "degeneres", "show"}},
  };

  for (const auto& [query, terms] : cases) {
    SCOPED_TRACE(query);

    std::map<irs::doc_id_t, irs::score_t> reference_scores;

    for (size_t segment_idx = 0; [[maybe_unused]] auto& segment : reader) {
      for (auto term_str : terms) {
        irs::ByTerm filter{TestAccount()};
        *filter.mutable_field_id() = bench::kTextFieldId;
        filter.mutable_options()->term =
          irs::ViewCast<irs::byte_type>(irs::bytes_view{
            reinterpret_cast<const irs::byte_type*>(term_str.data()),
            term_str.size()});
        tests::PreparedFilter prepared{filter, reader, &scorer};

        TestFetcher fetcher;
        auto it = prepared.ExecuteScored(segment_idx, fetcher);
        ASSERT_TRUE(it);

        auto score_func = it->PrepareScore();
        EXPECT_FALSE(score_func.IsDefault())
          << "Score function is default for term: " << term_str;

        for (auto doc = it->Next(); !irs::doc_limits::eof(doc);
             doc = it->Next()) {
          fetcher.Fetch(doc);
          it->FetchScoreArgs(0);
          irs::score_t s = score_func.Score();
          reference_scores[doc] += s;
        }
      }
      ++segment_idx;
    }
    ASSERT_GT(reference_scores.size(), 0u) << "No reference docs found";

    auto filter = gExecutor->ParseFilter(std::string{query}, true);
    ASSERT_TRUE(filter);

    tests::PreparedFilter prepared{*filter, reader, &scorer};

    // 1) Compare via advance + Score
    {
      std::map<irs::doc_id_t, irs::score_t> bd_scores;
      for (size_t i = 0; [[maybe_unused]] auto& segment : reader) {
        TestFetcher fetcher;
        auto it = prepared.ExecuteScored(i, fetcher);
        auto score_func = it->PrepareScore();

        for (auto doc = it->Next(); !irs::doc_limits::eof(doc);
             doc = it->Next()) {
          fetcher.Fetch(doc);
          it->FetchScoreArgs(0);
          irs::score_t s = score_func.Score();
          bd_scores[doc] = s;
        }
        ++i;
      }

      EXPECT_EQ(bd_scores.size(), reference_scores.size())
        << "advance: doc count mismatch";

      for (auto& [doc, ref_score] : reference_scores) {
        auto it = bd_scores.find(doc);
        ASSERT_NE(it, bd_scores.end())
          << "advance: ref doc " << doc << " missing from BD";
        EXPECT_FLOAT_EQ(it->second, ref_score)
          << "advance: score mismatch doc " << doc;
      }
    }

    auto cmp = [](const auto& a, const auto& b) {
      return std::tie(b.score, a.doc) < std::tie(a.score, b.doc);
    };

    std::vector<irs::ScoreDoc> ref_top;
    ref_top.reserve(reference_scores.size());
    for (auto& [doc, score] : reference_scores) {
      ref_top.emplace_back(score, doc);
    }
    absl::c_sort(ref_top, cmp);

    // 2) Compare via Collect (ExecuteTopKWithCount)
    {
      static constexpr size_t kCount = 100;
      std::vector<irs::ScoreDoc> hits(kCount);
      const auto count = irs::ExecuteTopK(reader, *filter, scorer, kCount,
                                          false, std::span{hits});

      EXPECT_EQ(count, reference_scores.size()) << "Collect: count mismatch";

      absl::c_sort(hits, cmp);

      const size_t result_count = std::min<size_t>(kCount, count);

      for (size_t i = 0; i < result_count; ++i) {
        EXPECT_EQ(hits[i].doc, ref_top[i].doc)
          << "Collect: rank " << i << " doc mismatch";
        EXPECT_FLOAT_EQ(hits[i].score, ref_top[i].score)
          << "Collect: rank " << i << " score mismatch doc " << hits[i].doc;
      }
    }

    // 3) Compare via ExecuteTopK (score pruning path)
    // Scores may differ at ULP level due to different FP accumulation order.
    {
      static constexpr size_t kCount = 100;
      std::vector<irs::ScoreDoc> hits(kCount);
      irs::ExecuteTopK(reader, *filter, scorer, kCount, true, std::span{hits});

      absl::c_sort(hits, cmp);

      const size_t result_count = std::min<size_t>(kCount, ref_top.size());

      for (size_t i = 0; i < result_count; ++i) {
        EXPECT_FLOAT_EQ(hits[i].score, ref_top[i].score)
          << "Pruned: rank " << i << " score mismatch doc " << hits[i].doc;
      }
    }
  }
}

// Asking for a report must not change which documents there are: a report is a
// way of looking, not a different query. Printing stays off here -- it is a
// line per matching document, thousands of them over the query set.
TEST_F(LoadTest, ReportIsOnlyAWayOfLooking) {
  ASSERT_NE(nullptr, gExecutor);

  // Every hit printed, over this corpus, is tens of millions of lines in a CI
  // log. These assertions are about the documents, never the text.
  gExecutor->SetPrintSink(_null_sink);

  for (auto query : kQueries) {
    SCOPED_TRACE(query);

    const auto docs = gExecutor->ExecuteEmitDocs(query, {});
    const auto docs_hash = gExecutor->ExecuteEmitDocs(query, {.hash = true});
    const auto docs_both =
      gExecutor->ExecuteEmitDocs(query, {.hash = true, .print = false});
    EXPECT_EQ(docs.count, docs_hash.count);
    EXPECT_EQ(docs.count, docs_both.count);
    EXPECT_EQ(docs_hash.hash, docs_both.hash);
    EXPECT_NE(0, docs.count);

    const auto scored = gExecutor->ExecuteEmitHits(query, {});
    const auto scored_hash = gExecutor->ExecuteEmitHits(query, {.hash = true});
    const auto scored_both =
      gExecutor->ExecuteEmitHits(query, {.hash = true, .print = false});
    EXPECT_EQ(scored.count, scored_hash.count);
    EXPECT_EQ(scored.count, scored_both.count);
    EXPECT_EQ(scored_hash.hash, scored_both.hash);

    // the same documents, however they were asked for
    EXPECT_EQ(docs.count, scored.count);
  }
}

TEST_F(LoadTest, TopKPrunedAndExactAgree) {
  ASSERT_NE(nullptr, gExecutor);

  for (auto query : kQueries) {
    SCOPED_TRACE(query);

    gExecutor->ExecuteTopK(100, query);
    const auto pruned = gExecutor->HashResults();
    gExecutor->ExecuteTopKWithCount(100, query);
    EXPECT_EQ(pruned, gExecutor->HashResults());
  }
}

TEST_F(LoadTest, AdvanceVsFillBlock) {
  auto factories = MakeFactories(*gExecutor);
  TestAdvanceVsFillBlock(gExecutor->GetReader(), factories, kWindowSizes);
}

TEST_F(LoadTest, AdvanceVsEmitDocs) {
  auto factories = MakeFactories(*gExecutor);
  TestAdvanceVsEmitDocs(gExecutor->GetReader(), factories, kWindowSizes);
}

TEST_F(LoadTest, SeekVsFillBlock) {
  auto factories = MakeFactories(*gExecutor);
  TestSeekVsFillBlock(gExecutor->GetReader(), factories, kWindowSizes);
}

TEST_F(LoadTest, InterleavedSeekFillBlock) {
  auto factories = MakeFactories(*gExecutor);
  TestInterleavedSeekFillBlock(gExecutor->GetReader(), factories, kWindowSizes);
}

TEST_F(LoadTest, AdvanceSkipFillBlock) {
  auto factories = MakeFactories(*gExecutor);
  TestAdvanceSkipFillBlock(gExecutor->GetReader(), factories, kWindowSizes,
                           kAdvanceSkips);
}

TEST_F(LoadTest, SeekSkipFillBlock) {
  auto factories = MakeFactories(*gExecutor);
  TestSeekSkipFillBlock(gExecutor->GetReader(), factories, kWindowSizes,
                        kSeekSkips);
}

// The command grammar the benchmark driver speaks. Named `LoadTest...` so the
// filter CI runs picks it up; it needs no corpus.
TEST(LoadTestCommands, Kinds) {
  using bench::Kind;

  auto cmd = bench::ParseCommand("count");
  EXPECT_EQ(Kind::Count, cmd.kind);
  EXPECT_FALSE(cmd.report.hash);
  EXPECT_FALSE(cmd.report.print);

  EXPECT_EQ(Kind::Docs, bench::ParseCommand("docs").kind);
  EXPECT_EQ(Kind::Hits, bench::ParseCommand("hits").kind);

  cmd = bench::ParseCommand("top_100");
  EXPECT_EQ(Kind::Top, cmd.kind);
  EXPECT_EQ(100, cmd.k);
  EXPECT_TRUE(cmd.prune);
}

TEST(LoadTestCommands, AnyK) {
  for (const auto [name, k] :
       {std::pair<std::string_view, uint32_t>{"top_1", 1},
        {"top_7", 7},
        {"top_1000", 1000},
        {"top_4294967295", 4294967295}}) {
    const auto cmd = bench::ParseCommand(name);
    EXPECT_EQ(bench::Kind::Top, cmd.kind) << name;
    EXPECT_EQ(k, cmd.k) << name;
  }
}

TEST(LoadTestCommands, CountSuffixTurnsPruningOff) {
  const auto cmd = bench::ParseCommand("top_100_count");
  EXPECT_EQ(bench::Kind::Top, cmd.kind);
  EXPECT_EQ(100, cmd.k);
  EXPECT_FALSE(cmd.prune);
}

TEST(LoadTestCommands, HashAndPrintEitherOrBoth) {
  for (const auto* name :
       {"docs_hash", "hits_hash", "top_10_hash", "top_10_count_hash"}) {
    const auto cmd = bench::ParseCommand(name);
    EXPECT_NE(bench::Kind::Unsupported, cmd.kind) << name;
    EXPECT_TRUE(cmd.report.hash) << name;
    EXPECT_FALSE(cmd.report.print) << name;
  }

  const auto printed = bench::ParseCommand("docs_print");
  EXPECT_EQ(bench::Kind::Docs, printed.kind);
  EXPECT_FALSE(printed.report.hash);
  EXPECT_TRUE(printed.report.print);

  for (const auto* name : {"docs_hash_print", "docs_print_hash",
                           "top_3_print_hash", "hits_hash_print"}) {
    const auto cmd = bench::ParseCommand(name);
    EXPECT_NE(bench::Kind::Unsupported, cmd.kind) << name;
    EXPECT_TRUE(cmd.report.hash) << name;
    EXPECT_TRUE(cmd.report.print) << name;
  }
}

TEST(LoadTestCommands, WhatIsNotACommand) {
  for (const auto* name : {// a count is a number and nothing else
                           "count_hash", "count_print",
                           // each modifier at most once
                           "docs_hash_hash", "docs_print_print",
                           // a top-k needs a count of its own
                           "top_", "top_0", "top_abc", "top_10x", "top_-1",
                           // and the rest is not a command at all
                           "", "bogus", "docs_debug", "_hash"}) {
    EXPECT_EQ(bench::Kind::Unsupported, bench::ParseCommand(name).kind) << name;
  }
}

TEST_F(LoadTest, CountRangeMatchesWhole) {
  auto factories = MakeFactories(*gExecutor);
  TestCountRangeMatchesWhole(gExecutor->GetReader(), factories, kWindowSizes);
}

TEST_F(LoadTest, DocsRangeMatchesWhole) {
  auto factories = MakeFactories(*gExecutor);
  TestDocsRangeMatchesWhole(gExecutor->GetReader(), factories, kWindowSizes);
}

TEST_F(LoadTest, HitsRangeMatchesWhole) {
  auto scorer = irs::BM25::Make(TestAccount(), irs::BM25::Options{});
  ASSERT_TRUE(scorer);
  auto factories = MakeFactories(*gExecutor);
  TestHitsRangeMatchesWhole(gExecutor->GetReader(), factories, kWindowSizes,
                            *gExecutor, *scorer);
}

TEST_F(LoadTest, TopRangeMatchesWhole) {
  auto scorer = irs::BM25::Make(TestAccount(), irs::BM25::Options{});
  ASSERT_TRUE(scorer);
  auto factories = MakeFactories(*gExecutor);
  TestTopRangeMatchesWhole(gExecutor->GetReader(), factories, kWindowSizes,
                           *gExecutor, *scorer);
}
