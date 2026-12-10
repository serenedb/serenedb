////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2022 ArangoDB GmbH, Cologne, Germany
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
////////////////////////////////////////////////////////////////////////////////

#include <bit>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/formats/flush_state.hpp>
#include <iresearch/formats/index/segment_index.hpp>
#include <iresearch/formats/posting/reader.hpp>
#include <iresearch/formats/posting/score_bound_writer.hpp>
#include <iresearch/formats/posting/writer.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/detail/posting_count.hpp>
#include <iresearch/search/detail/posting_fill.hpp>
#include <iresearch/search/detail/window.hpp>
#include <iresearch/search/scorers/score_function.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <iresearch/search/top/make.hpp>
#include <limits>
#include <random>

#include "formats_test_case_base.hpp"
#include "index_dir.hpp"
#include "scripted_file_system.hpp"
#include "tests_shared.hpp"
#include "utils/write_helpers.hpp"

namespace {

struct FreqScorerContext final : public irs::ScoreOperator {
  FreqScorerContext(const irs::FreqBlockAttr* freq) : freq_source{freq} {}

  template<irs::ScoreMergeType MergeType = irs::ScoreMergeType::Noop>
  void ScoreImpl(irs::score_t* res, irs::scores_size_t n) const noexcept {
    for (irs::scores_size_t i = 0; i != n; ++i) {
      irs::Merge<MergeType>(res[i],
                            static_cast<irs::score_t>(freq_source->value[i]));
    }
  }

  void Score(irs::score_t* res, irs::scores_size_t n) const noexcept final {
    ScoreImpl(res, n);
  }
  void ScoreSum(irs::score_t* res, irs::scores_size_t n) const noexcept final {
    ScoreImpl<irs::ScoreMergeType::Sum>(res, n);
  }
  void ScoreMax(irs::score_t* res, irs::scores_size_t n) const noexcept final {
    ScoreImpl<irs::ScoreMergeType::Max>(res, n);
  }
  void ScorePostingBlock(irs::score_t* res) const noexcept final {
    ScoreImpl(res, irs::kPostingBlock);
  }

  const irs::FreqBlockAttr* freq_source;
};

struct FreqScorer : irs::ScorerBase<void> {
  irs::IndexFeatures GetIndexFeatures() const final {
    return irs::IndexFeatures::Freq;
  }

  irs::ScoreFunction PrepareScorer(const irs::ScoreContext& ctx) const final {
    auto* freq = irs::get<irs::FreqBlockAttr>(ctx.doc_attrs);
    EXPECT_NE(nullptr, freq);

    return irs::ScoreFunction::Make<FreqScorerContext>(ctx.memory, freq);
  }

  irs::ScoreBoundWriter::ptr PrepareScoreBoundWriter(
    irs::TrackedAllocator<> alloc) const final {
    return irs::MakeTrackedUnique<irs::FreqNormWriter<irs::kScoreBoundMaxFreq>>(
      alloc);
  }

  irs::ScoreBoundSource::ptr PrepareScoreBoundSource(
    irs::PlanMemory& memory) const final {
    return irs::MakeArenaUnique<irs::FreqNormSource<irs::kScoreBoundFreq>>(
      memory);
  }

  bool HasScoreBounds() const noexcept final { return true; }
};

class MockPostingsField final : public irs::TermReader {
 public:
  MockPostingsField(irs::FieldMeta meta, irs::PostingsHandles handles,
                    bool has_score_bounds, uint64_t docs_count)
    : _meta{std::move(meta)},
      _handles{handles},
      _docs_count{docs_count},
      _has_score_bounds{has_score_bounds} {}

  irs::Attribute* GetMutable(irs::TypeInfo::type_id) noexcept final {
    return nullptr;
  }
  irs::SeekTermIterator::ptr iterator(irs::ArenaAllocator& arena) const final {
    return irs::SeekTermIterator::empty(arena);
  }
  irs::SeekTermIterator::ptr iterator(const irs::RegexpAcceptor&,
                                      irs::ArenaAllocator& arena) const final {
    return irs::SeekTermIterator::empty(arena);
  }
  irs::SeekTermIterator::ptr iterator(const irs::LevenshteinAcceptor&,
                                      irs::ArenaAllocator& arena) const final {
    return irs::SeekTermIterator::empty(arena);
  }
  irs::SeekTermIterator::ptr iterator(const irs::LevenshteinPrefixAcceptor&,
                                      irs::ArenaAllocator& arena) const final {
    return irs::SeekTermIterator::empty(arena);
  }
  irs::SeekTermIterator::ptr iterator(const irs::RegexpConjunction&,
                                      irs::ArenaAllocator& arena) const final {
    return irs::SeekTermIterator::empty(arena);
  }
  irs::SeekTermIterator::ptr iterator(const irs::FuzzyConjunction&,
                                      irs::ArenaAllocator& arena) const final {
    return irs::SeekTermIterator::empty(arena);
  }
  void ReadDocs(const irs::PostingMeta&, Acceptor) const final {}
  irs::PostingMeta Lookup(irs::bytes_view) const final { return {}; }
  void LookupBatch(size_t, TermAt, FoundTerm) const final {}
  bool CoverRange(irs::bytes_view, irs::bytes_view, TermVisitor) const final {
    return false;
  }
  const irs::FieldMeta& meta() const final { return _meta; }
  size_t size() const final { return 1; }
  uint64_t docs_count() const final { return _docs_count; }
  irs::bytes_view min() const final { return {}; }
  irs::bytes_view max() const final { return {}; }
  bool HasScoreBounds() const final { return _has_score_bounds; }
  irs::PostingsHandles Handles() const noexcept final { return _handles; }

 private:
  irs::FieldMeta _meta;
  irs::PostingsHandles _handles;
  uint64_t _docs_count;
  bool _has_score_bounds;
};

class SkipList {
 public:
  struct Step {
    irs::doc_id_t key;
    irs::score_t freq;
  };

  struct Level {
    const irs::doc_id_t step;
    std::vector<Step> steps;
  };

  static SkipList Make(tests::FormatTestCase::TestPostings& it,
                       irs::doc_id_t skip_0, irs::doc_id_t skip_n,
                       irs::doc_id_t count);

  SkipList() = default;

  size_t Size() const noexcept { return _skip_list.size(); }
  irs::score_t At(size_t level, irs::doc_id_t doc) const noexcept {
    EXPECT_LT(level, _skip_list.size());

    auto& [_, data] = _skip_list[level];
    auto it = absl::c_lower_bound(
      data, Step{doc, 0.f},
      [](const auto& lhs, const auto& rhs) { return lhs.key < rhs.key; });

    EXPECT_NE(it, std::end(data));
    return it->freq;
  }

 private:
  explicit SkipList(std::vector<Level>&& skip_list)
    : _skip_list{std::move(skip_list)} {
    for (auto& [_, level] : _skip_list) {
      EXPECT_TRUE(absl::c_is_sorted(
        level,
        [](const auto& lhs, const auto& rhs) { return lhs.key < rhs.key; }));
    }
  }

  std::vector<Level> _skip_list;
};

SkipList SkipList::Make(tests::FormatTestCase::TestPostings& it,
                        irs::doc_id_t skip_0, irs::doc_id_t skip_n,
                        irs::doc_id_t count) {
  size_t num_levels = 0;
  if (skip_0 < count) {
    num_levels = 1;
    for (auto n = count / skip_0; n >= skip_n; n /= skip_n) {
      ++num_levels;
    }
  }
  EXPECT_GT(num_levels, 0);

  std::vector<Level> skip_list;
  skip_list.reserve(num_levels);

  auto step = static_cast<irs::doc_id_t>(
    skip_0 * static_cast<size_t>(std::pow(skip_n, num_levels - 1)));

  for (; num_levels; --num_levels) {
    skip_list.emplace_back(Level{step, std::vector{Step{0U, 0.f}}});
    step /= skip_n;
  }

  auto add = [&](irs::doc_id_t i, irs::doc_id_t doc, irs::score_t freq) {
    for (auto& [step, level] : skip_list) {
      if (level.size() * step < count) {
        ASSERT_FALSE(level.empty());
        level.back() = {doc, std::max(level.back().freq, freq)};
        if (0 == (i % step)) {
          level.emplace_back(Step{0, 0.f});
        }
      }
    }
  };

  for (irs::doc_id_t i = 1; !irs::doc_limits::eof(it.Next()); ++i) {
    add(i, it.Value(), static_cast<irs::score_t>(it.GetFreq()));
  }

  for (auto& [step, level] : skip_list) {
    level.back() = {irs::doc_limits::eof(),
                    std::numeric_limits<irs::score_t>::max()};
  }

  return SkipList{std::move(skip_list)};
}

void AssertSkipList(const SkipList& expected_freqs, irs::doc_id_t doc,
                    uint32_t threshold) {
  const auto size = expected_freqs.Size();
  if (size == 0) {
    return;
  }
  // Block containing this doc at each level must have max freq >= threshold,
  // otherwise score pruning would have skipped it.
  for (size_t i = 0; i < size; ++i) {
    const auto expected_freq = expected_freqs.At(i, doc);
    if (expected_freq != std::numeric_limits<irs::score_t>::max()) {
      ASSERT_GE(expected_freq, static_cast<irs::score_t>(threshold));
    }
  }
}

class Format15TestCase : public tests::FormatTestCase {
 public:
  static constexpr auto kNone = irs::IndexFeatures::None;
  static constexpr auto kFreq = irs::IndexFeatures::Freq;
  static constexpr auto kPos =
    irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
  static constexpr auto kOffs = irs::IndexFeatures::Freq |
                                irs::IndexFeatures::Pos |
                                irs::IndexFeatures::Offs;

  using Doc = std::pair<irs::doc_id_t, uint32_t>;
  using Docs = std::vector<Doc>;
  using DocsView = std::span<const Doc>;

  Docs GenerateDocs(size_t count, float mean, float dev, size_t step);

  struct ReadMeta {
    irs::PostingMeta meta;
    std::unique_ptr<irs::PostingsReader> reader;
    tests::Records records;
  };

  ReadMeta WriteReadMeta(const tests::IndexDir& dir, DocsView docs,
                         irs::ScorerPtr scorer, irs::IndexFeatures features);

  void AssertPostingsWalk(irs::PostingsReader& reader, DocsView docs,
                          irs::IndexFeatures field_features,
                          irs::IndexFeatures features,
                          const irs::PostingMeta& meta);
  void AssertBackwardsNext(irs::PostingsReader& reader, DocsView docs,
                           irs::IndexFeatures field_features,
                           irs::IndexFeatures features,
                           const irs::PostingMeta& meta, size_t part,
                           size_t parts);
  void AssertDocsSeq(irs::PostingsReader& reader, DocsView docs,
                     irs::IndexFeatures field_features,
                     irs::IndexFeatures features, const irs::PostingMeta& meta);
  void AssertDocsRandom(irs::PostingsReader& reader, DocsView docs,
                        irs::IndexFeatures field_features,
                        irs::IndexFeatures features,
                        const irs::PostingMeta& meta, size_t seed, size_t inc);
  void AssertCornerCases(irs::PostingsReader& reader, DocsView docs,
                         irs::IndexFeatures field_features,
                         irs::IndexFeatures features,
                         const irs::PostingMeta& meta);
  void AssertPostings(DocsView docs, irs::IndexFeatures field_features,
                      irs::IndexFeatures features, size_t part = 0,
                      size_t parts = 1);
  void AssertPruned(DocsView docs, uint32_t threshold);
  void AssertPrunedPostings(DocsView docs, uint32_t threshold);
  void AssertStressPostings(DocsView docs);
  void AssertLongPostingsStress(irs::IndexFeatures field_features,
                                irs::IndexFeatures features, size_t part,
                                size_t parts) {
    static constexpr size_t kCount = 10000;
    AssertPostings(GenerateDocs(kCount, 50.f, 13.f, 1), field_features,
                   features, part, parts);
  }

 protected:
  static tests::SeekPostings::ptr GetIterator(irs::PlanMemory& memory,
                                              irs::PostingsReader& reader,
                                              irs::IndexFeatures field_features,
                                              irs::IndexFeatures features,
                                              const irs::PostingMeta& meta) {
    return tests::MakeSeekPostings(memory, meta, reader.Handles(),
                                   field_features, features,
                                   HasScoreBounds(field_features));
  }

  static irs::top::Root::ptr MakePruned(irs::PlanMemory& memory,
                                        const MockPostingsField& field,
                                        const irs::PostingMeta& meta,
                                        const irs::Scorer& scorer,
                                        irs::ColumnArgsFetcher& fetcher,
                                        uint32_t k) {
    static constexpr irs::byte_type kStats[1]{};

    if (irs::detail::DocOf(field) == nullptr) {
      return {};
    }

    const irs::detail::PostingClause posting{
      .state = irs::TermState{&field, meta},
      .stats = {.stats = kStats, .scorer = &scorer}};
    const irs::top::Context ctx{
      .memory = memory, .scorer = scorer, .fetcher = fetcher, .k = k};

    return irs::top::MakePrunedPosting(posting, irs::SegmentView::Empty(), ctx);
  }

  static bool HasScoreBounds(irs::IndexFeatures field_features) noexcept {
    return irs::IndexFeatures::None != (field_features & kFreq);
  }
};

Format15TestCase::ReadMeta Format15TestCase::WriteReadMeta(
  const tests::IndexDir& dir, DocsView docs, irs::ScorerPtr scorer,
  irs::IndexFeatures features) {
  EXPECT_TRUE(scorer);
  irs::PostingsWriter writer{TestAlloc()};
  irs::PostingMeta posting_meta;

  {
    const irs::FlushState state{
      .tracker = dir.Tracker("segment_name"),
      .norms = &irs::SegmentView::Empty().Base().Index().Norms(),
      .scorer = scorer,
      .doc_count = docs.back().first + 1,
      .index_features = features,
      .alloc = TestAlloc(),
    };

    auto out = dir.Create("attributes");
    EXPECT_FALSE(!out);
    tests::WriteStr(*out, std::string_view("file_header"));

    writer.Prepare(state);
    writer.BeginField(irs::FieldProperties{.index_features = features});

    TestPostings it{docs, features};
    writer.Write(it, posting_meta);
    const auto stats = writer.EndField();
    EXPECT_EQ(docs.size(), stats.docs_count);
    const uint64_t expected_has_score_bounds =
      irs::IndexFeatures::None != (features & irs::IndexFeatures::Freq);
    EXPECT_EQ(expected_has_score_bounds, stats.has_score_bounds);
    tests::WriteRecord(writer, *out, posting_meta);
    writer.End();
    out->Close();
  }

  const auto postings = tests::OpenPostings(dir, "segment_name");

  const auto in_file = dir.Open("attributes", duckdb::MappedFileAccess::NORMAL);
  duckdb::InputFileReader in{*in_file};
  EXPECT_FALSE(!in);
  [[maybe_unused]] const auto tmp = irs::ReadString<std::string>(in);

  auto reader = std::make_unique<irs::PostingsReader>();
  reader->Open(postings);

  auto records = tests::ReadRecords(in);
  const auto* begin = records.data.get();

  irs::PostingMeta read_meta;
  begin += tests::ReadRecord(begin, features, read_meta);

  {
    EXPECT_EQ(posting_meta.docs_count, read_meta.docs_count);
    EXPECT_EQ(posting_meta.doc_start, read_meta.doc_start);
    EXPECT_EQ(posting_meta.pos_start, read_meta.pos_start);
    EXPECT_EQ(posting_meta.pay_start, read_meta.pay_start);
    EXPECT_EQ(posting_meta.pos_offset, read_meta.pos_offset);
    EXPECT_EQ(posting_meta.doc_delta, read_meta.doc_delta);
  }

  EXPECT_EQ(begin, records.end);

  return {read_meta, std::move(reader), std::move(records)};
}

void Format15TestCase::AssertPostingsWalk(irs::PostingsReader& reader,
                                          DocsView docs,
                                          irs::IndexFeatures field_features,
                                          irs::IndexFeatures features,
                                          const irs::PostingMeta& meta) {
  irs::LocalBudget arena_budget{TestAccount()};
  irs::ArenaAllocator arena{arena_budget};
  irs::PostingsSlot slot{.arena = &arena};
  auto& postings = reader.Postings(field_features, features, meta,
                                   HasScoreBounds(field_features), slot);
  auto actual = tests::Docs(postings, features);

  TestPostings expected{docs, features};
  const bool has_freq = irs::IndexFeatures::None != (features & kFreq);

  while (!irs::doc_limits::eof(expected.Next())) {
    ASSERT_FALSE(irs::doc_limits::eof(actual->Next()));
    ASSERT_EQ(expected.Value(), actual->Value());
    if (has_freq) {
      ASSERT_EQ(expected.GetFreq(), actual->GetFreq());
    }
    AssertFrequencyAndPositions(expected, *actual, features);
  }

  ASSERT_TRUE(irs::doc_limits::eof(actual->Next()));
}

void Format15TestCase::AssertBackwardsNext(irs::PostingsReader& reader,
                                           DocsView docs,
                                           irs::IndexFeatures field_features,
                                           irs::IndexFeatures features,
                                           const irs::PostingMeta& meta,
                                           size_t part, size_t parts) {
  for (size_t back = part; back < docs.size(); back += parts) {
    const auto& doc = docs[docs.size() - 1 - back];
    TestPostings expected{docs, features};

    irs::PlanMemory memory{TestAlloc().Budget()};
    auto actual = GetIterator(memory, reader, field_features, features, meta);
    ASSERT_NE(nullptr, actual);

    ASSERT_FALSE(irs::doc_limits::valid(actual->Value()));
    ASSERT_EQ(doc.first, actual->Seek(doc.first));

    ASSERT_EQ(doc.first, expected.SeekTo(doc.first));
    AssertFrequencyAndPositions(expected, *actual, features);

    while (!irs::doc_limits::eof(expected.Next())) {
      ASSERT_FALSE(irs::doc_limits::eof(actual->Next()));
      ASSERT_EQ(expected.Value(), actual->Value());
      AssertFrequencyAndPositions(expected, *actual, features);
    }
    ASSERT_TRUE(irs::doc_limits::eof(actual->Next()));
    ASSERT_TRUE(irs::doc_limits::eof(actual->Value()));
  }
}

void Format15TestCase::AssertDocsRandom(irs::PostingsReader& reader,
                                        DocsView docs,
                                        irs::IndexFeatures field_features,
                                        irs::IndexFeatures features,
                                        const irs::PostingMeta& meta,
                                        size_t seed, size_t inc) {
  TestPostings expected{docs, features};

  irs::PlanMemory memory{TestAlloc().Budget()};
  auto actual = GetIterator(memory, reader, field_features, features, meta);
  ASSERT_NE(nullptr, actual);

  ASSERT_FALSE(irs::doc_limits::valid(actual->Value()));

  for (size_t i = seed, size = docs.size(); i < size; i += inc) {
    const auto& doc = docs[i];
    ASSERT_EQ(doc.first, actual->Seek(doc.first));
    // Seek to the same doc
    ASSERT_EQ(doc.first, actual->Seek(doc.first));
    // Seek to the smaller doc
    ASSERT_EQ(doc.first, actual->Seek(irs::doc_limits::invalid()));

    ASSERT_EQ(doc.first, expected.SeekTo(doc.first));
    AssertFrequencyAndPositions(expected, *actual, features);
  }

  if (inc == 1) {
    ASSERT_TRUE(irs::doc_limits::eof(actual->Next()));
    ASSERT_TRUE(irs::doc_limits::eof(actual->Value()));

    // Seek after the existing documents
    ASSERT_TRUE(irs::doc_limits::eof(actual->Seek(docs.back().first + 42)));
  }
}

void Format15TestCase::AssertDocsSeq(irs::PostingsReader& reader, DocsView docs,
                                     irs::IndexFeatures field_features,
                                     irs::IndexFeatures features,
                                     const irs::PostingMeta& meta) {
  TestPostings expected{docs, features};

  irs::PlanMemory memory{TestAlloc().Budget()};
  auto actual = GetIterator(memory, reader, field_features, features, meta);
  ASSERT_NE(nullptr, actual);

  ASSERT_FALSE(irs::doc_limits::valid(actual->Value()));

  while (!irs::doc_limits::eof(expected.Next())) {
    const auto expected_doc_id = expected.Value();
    ASSERT_FALSE(irs::doc_limits::eof(actual->Next()));

    ASSERT_EQ(expected_doc_id, actual->Value());
    ASSERT_EQ(expected_doc_id, actual->Seek(expected_doc_id));
    // seek to the same doc
    ASSERT_EQ(expected_doc_id, actual->Seek(expected_doc_id));
    // seek to the smaller doc
    ASSERT_EQ(expected_doc_id, actual->Seek(irs::doc_limits::invalid()));

    AssertFrequencyAndPositions(expected, *actual, features);
  }

  ASSERT_TRUE(irs::doc_limits::eof(actual->Next()));
  ASSERT_TRUE(irs::doc_limits::eof(actual->Value()));

  // seek after the existing documents
  ASSERT_TRUE(irs::doc_limits::eof(actual->Seek(docs.back().first + 42)));
}

Format15TestCase::Docs Format15TestCase::GenerateDocs(size_t count, float mean,
                                                      float dev, size_t step) {
  std::vector<std::pair<irs::doc_id_t, uint32_t>> docs;
  docs.reserve(count);
  std::generate_n(
    std::back_inserter(docs), count,
    [i = (irs::doc_limits::min)(), gen = std::mt19937{},
     distr = std::normal_distribution<float>{mean, dev}, step]() mutable {
      const irs::doc_id_t doc = i;
      const auto freq = static_cast<uint32_t>(std::roundf(distr(gen)));
      i += step;

      return std::make_pair(doc, freq);
    });

  auto check_docs = [](const auto& docs) {
    return std::is_sorted(
             std::begin(docs), std::end(docs),
             [](auto& lhs, auto& rhs) { return lhs.first < rhs.first; }) &&
           std::all_of(std::begin(docs), std::end(docs), [](auto& v) {
             return static_cast<int32_t>(v.second) > 0;
           });
  };
  EXPECT_TRUE(check_docs(docs));

  return docs;
}

void Format15TestCase::AssertCornerCases(irs::PostingsReader& reader,
                                         DocsView docs,
                                         irs::IndexFeatures field_features,
                                         irs::IndexFeatures features,
                                         const irs::PostingMeta& meta) {
  irs::PlanMemory memory{TestAlloc().Budget()};
  // next + seek to eof
  {
    auto it = GetIterator(memory, reader, field_features, features, meta);
    ASSERT_FALSE(irs::doc_limits::valid(it->Value()));
    ASSERT_TRUE(!irs::doc_limits::eof(it->Next()));
    ASSERT_EQ(docs.front().first, it->Value());
    ASSERT_TRUE(irs::doc_limits::eof(it->Seek(docs.back().first + 42)));
  }

  // Seek to irs::doc_limits::invalid()
  {
    auto it = GetIterator(memory, reader, field_features, features, meta);
    ASSERT_FALSE(irs::doc_limits::valid(it->Value()));
    ASSERT_FALSE(irs::doc_limits::valid(it->Seek(irs::doc_limits::invalid())));
    ASSERT_TRUE(!irs::doc_limits::eof(it->Next()));
    ASSERT_EQ(docs.front().first, it->Value());
  }

  // Seek to irs::doc_limits::eof()
  {
    auto it = GetIterator(memory, reader, field_features, features, meta);
    ASSERT_FALSE(irs::doc_limits::valid(it->Value()));
    ASSERT_TRUE(irs::doc_limits::eof(it->Seek(irs::doc_limits::eof())));
    ASSERT_FALSE(!irs::doc_limits::eof(it->Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it->Value()));
  }
}

void Format15TestCase::AssertPostings(DocsView docs,
                                      irs::IndexFeatures field_features,
                                      irs::IndexFeatures features, size_t part,
                                      size_t parts) {
  FreqScorer scorer;
  const irs::Scorer* scorer_ptr = &scorer;

  auto dir = get_directory(*this);
  ASSERT_NE(nullptr, dir);
  auto [meta, reader, records] =
    WriteReadMeta(*dir, docs, scorer_ptr, field_features);
  ASSERT_NE(nullptr, reader);

  ASSERT_EQ((field_features & features), features);

  if (part == 0) {
    {
      irs::FieldMeta field_meta;
      field_meta.index_features = field_features;
      MockPostingsField field{field_meta, reader->Handles(),
                              HasScoreBounds(field_features), docs.size()};
      const bool expected_pruned =
        HasScoreBounds(field_features) && docs.size() > GetPostingsBlockSize();
      irs::PlanMemory memory{TestAlloc().Budget()};
      TestFetcher fetcher;
      ASSERT_EQ(expected_pruned,
                MakePruned(memory, field, meta, scorer, fetcher, 1) != nullptr);
    }

    AssertPostingsWalk(*reader, docs, field_features, features, meta);

    AssertCornerCases(*reader, docs, field_features, features, meta);

    AssertDocsSeq(*reader, docs, field_features, features, meta);

    AssertDocsRandom(*reader, docs, field_features, features, meta,
                     GetPostingsBlockSize() - 1, GetPostingsBlockSize());

    AssertDocsRandom(*reader, docs, field_features, features, meta,
                     GetPostingsBlockSize(), GetPostingsBlockSize());

    AssertDocsRandom(*reader, docs, field_features, features, meta, 0, 1);

    AssertDocsRandom(*reader, docs, field_features, features, meta, 0, 5);
  }

  AssertBackwardsNext(*reader, docs, field_features, features, meta, part,
                      parts);
}

void Format15TestCase::AssertPruned(DocsView docs, uint32_t threshold) {
  ASSERT_GT(docs.size(), GetPostingsBlockSize());

  FreqScorer scorer;
  const irs::Scorer* scorer_ptr = &scorer;

  auto dir = get_directory(*this);
  ASSERT_NE(nullptr, dir);
  auto [meta, reader, records] = WriteReadMeta(*dir, docs, scorer_ptr, kFreq);
  ASSERT_NE(nullptr, reader);

  irs::FieldMeta field_meta;
  field_meta.index_features = kFreq;
  MockPostingsField field{field_meta, reader->Handles(), true, docs.size()};

  const auto k = static_cast<uint32_t>(docs.size() + 1);
  irs::PlanMemory memory{TestAlloc().Budget()};
  TestFetcher fetcher;
  auto root = MakePruned(memory, field, meta, scorer, fetcher, k);
  ASSERT_NE(nullptr, root);

  std::atomic<irs::score_t> score_threshold{
    static_cast<irs::score_t>(threshold)};
  std::vector<irs::ScoreDoc> hits(k);
  irs::LoserScoreCollector collector{score_threshold, hits, TestAlloc()};
  root->Run(irs::doc_limits::min(), irs::doc_limits::eof(), collector);

  Docs expected;
  for (const auto& doc : docs) {
    if (static_cast<irs::score_t>(doc.second) > score_threshold) {
      expected.emplace_back(doc);
    }
  }

  hits.resize(collector.AcceptedCount());
  std::sort(std::begin(hits), std::end(hits),
            [](const auto& lhs, const auto& rhs) { return lhs.doc < rhs.doc; });

  ASSERT_EQ(expected.size(), hits.size());
  for (size_t i = 0, size = hits.size(); i != size; ++i) {
    ASSERT_EQ(expected[i].first, hits[i].doc);
    ASSERT_EQ(static_cast<irs::score_t>(expected[i].second), hits[i].score);
  }

  TestPostings walk{docs, kFreq};
  const auto skip_list = SkipList::Make(
    walk, GetPostingsBlockSize(), 8, static_cast<irs::doc_id_t>(docs.size()));
  for (const auto& hit : hits) {
    AssertSkipList(skip_list, hit.doc, threshold);
  }

  const size_t block = GetPostingsBlockSize();
  size_t visited = 0;
  for (size_t i = 0; i < docs.size(); i += block) {
    const auto len = std::min(block, docs.size() - i);
    uint32_t max_freq = 0;
    for (size_t j = i; j != i + len; ++j) {
      max_freq = std::max(max_freq, docs[j].second);
    }
    if (i == 0 || len != block || max_freq > threshold) {
      visited += len;
    }
  }

  ASSERT_LE(collector.TotalMatches(), visited);
  ASSERT_GE(collector.TotalMatches(), hits.size());
}

void Format15TestCase::AssertPrunedPostings(DocsView docs, uint32_t threshold) {
  AssertPostings(docs, kFreq, kFreq);

  AssertPruned(docs, threshold);
}

void Format15TestCase::AssertStressPostings(DocsView docs) {
  AssertPostings(docs, kNone, kNone);
  AssertPostings(docs, kOffs, kNone);
  AssertPostings(docs, kFreq, kFreq);
  AssertPostings(docs, kPos, kPos);
  AssertPostings(docs, kOffs, kOffs);
}

static const auto kTestDirs = ::testing::ValuesIn(tests::kDirParams);

static const auto kTestValues = ::testing::Combine(kTestDirs);

// Generic tests
using tests::FormatTestCase;
INSTANTIATE_TEST_SUITE_P(Format15Test, FormatTestCase, kTestValues,
                         FormatTestCase::to_string);

// 1.5 specific tests

TEST_P(Format15TestCase, SingletonPostings) {
  static constexpr size_t kCount = 1;
  ASSERT_TRUE(kCount < GetPostingsBlockSize());

  const auto docs = GenerateDocs(kCount, 50.f, 14.f, 1);

  AssertStressPostings(docs);
}

TEST_P(Format15TestCase, ShortPostings) {
  static constexpr size_t kCount = 117;  // < postings_writer::BLOCK_SIZE
  ASSERT_TRUE(kCount < GetPostingsBlockSize());

  const auto docs = GenerateDocs(kCount, 50.f, 14.f, 1);

  AssertStressPostings(docs);
}

TEST_P(Format15TestCase, BlockPostings) {
  const auto docs = GenerateDocs(GetPostingsBlockSize(), 50.f, 14.f, 1);

  AssertStressPostings(docs);
}

TEST_P(Format15TestCase, LongPostingsPruneThreshold60) {
  static constexpr size_t kCount = 10000;
  static constexpr uint32_t kThreshold = 60;
  // N(40,7): block max ~ 40+3.12*7 ~ 62, so roughly half blocks are pruned
  const auto docs = GenerateDocs(kCount, 40.f, 7.f, 1);

  AssertPrunedPostings(docs, kThreshold);
}

TEST_P(Format15TestCase, LongPostingsPruneThreshold100) {
  static constexpr size_t kCount = 10000;
  static constexpr uint32_t kThreshold = 100;
  // N(50,13): block max ~ 50+3.12*13 ~ 91, so most blocks are pruned
  const auto docs = GenerateDocs(kCount, 50.f, 13.f, 1);

  AssertPrunedPostings(docs, kThreshold);
}

TEST_P(Format15TestCase, AReaderReadsTheBlocksItHintedWithoutTheirPages) {
  static constexpr size_t kBlocks = 1024;
  const size_t block = GetPostingsBlockSize();
  const auto docs = GenerateDocs(kBlocks * block, 8.f, 1.f, 100);
  FreqScorer scorer;
  auto dir = get_directory(*this);
  ASSERT_NE(nullptr, dir);
  auto [meta, reader, records] = WriteReadMeta(*dir, docs, &scorer, kPos);
  ASSERT_NE(nullptr, reader);

  tests::ScriptedFileSystem fs{dir->Fs()};
  const auto open = [&](std::string_view ext) {
    return fs.OpenInputFile(
      fs.JoinPath(dir->Root(), irs::FileName("segment_name", ext)),
      duckdb::MappedFileAccess::RANDOM);
  };
  const auto pos_in = open(irs::PostingsWriter::kPosExt);
  const auto doc_in = open(irs::PostingsWriter::kDocExt);
  ASSERT_NE(nullptr, fs.mapped);
  auto& doc_pages = *fs.mapped;
  irs::detail::PostingPos<duckdb::MemoryReader, true> follower{
    meta, doc_in.get(), kPos, *pos_in, nullptr};
  ASSERT_EQ(docs.front().first, follower.Next());

  const auto page = static_cast<uint64_t>(::sysconf(_SC_PAGESIZE));
  const auto from = (meta.doc_start / page + 1) * page;
  const auto to = (meta.doc_start + meta.doc_delta) / page * page;
  ASSERT_LT(from + 16 * page, to);
  ASSERT_NO_FATAL_FAILURE(doc_pages.Drop(from, to - from));
  doc_pages.prefetched.clear();

  const irs::doc_id_t targets[]{
    docs[100 * block + 5].first,
    docs[300 * block + 70].first,
    docs[600 * block].first,
    docs[900 * block + 127].first,
  };
  irs::detail::DocSpan spans[std::size(targets)];
  for (size_t i = 0; i != std::size(targets); ++i) {
    spans[i] = {.first = targets[i], .last = targets[i]};
  }
  ASSERT_TRUE(follower.HintSpans(spans));
  EXPECT_FALSE(doc_pages.prefetched.empty());
  for (const auto target : targets) {
    ASSERT_EQ(target, follower.Seek(target));
  }
  EXPECT_EQ(0, doc_pages.faults);
  EXPECT_FALSE(follower.HintSpans(spans));

  ASSERT_NO_FATAL_FAILURE(doc_pages.Drop(from, to - from));
  duckdb::PageResidency::Invalidate();
  doc_pages.prefetched.clear();
  const auto ahead = docs[950 * block + 9].first;
  const irs::detail::DocSpan behind_and_ahead[]{
    {.first = targets[2], .last = targets[2]},
    {.first = ahead, .last = ahead},
  };
  ASSERT_TRUE(follower.HintSpans(behind_and_ahead));
  EXPECT_FALSE(doc_pages.prefetched.empty());
  ASSERT_EQ(ahead, follower.Seek(ahead));
  EXPECT_EQ(0, doc_pages.faults);
}

TEST_P(Format15TestCase, AWholeListReaderHintsPastWhereItLandedOnly) {
  static constexpr size_t kBlocks = 2048;
  static constexpr auto kWindow = irs::detail::kWindowDocs;
  const size_t block = GetPostingsBlockSize();
  const auto docs = GenerateDocs(kBlocks * block, 8.f, 1.f, 2);
  FreqScorer scorer;
  auto dir = get_directory(*this);
  ASSERT_NE(nullptr, dir);
  auto [meta, reader, records] = WriteReadMeta(*dir, docs, &scorer, kFreq);
  ASSERT_NE(nullptr, reader);

  tests::ScriptedFileSystem fs{dir->Fs()};
  const auto doc_in = fs.OpenInputFile(
    fs.JoinPath(dir->Root(),
                irs::FileName("segment_name", irs::PostingsWriter::kDocExt)),
    duckdb::MappedFileAccess::RANDOM);
  ASSERT_NE(nullptr, fs.mapped);
  auto& doc_pages = *fs.mapped;
  const auto page = static_cast<uint64_t>(::sysconf(_SC_PAGESIZE));
  const auto from = (meta.doc_start / page + 2) * page;
  const auto to = (meta.doc_start + meta.doc_delta) / page * page;
  ASSERT_LT(from + 16 * page, to);
  const auto drop = [&] {
    ASSERT_NO_FATAL_FAILURE(doc_pages.Drop(from, to - from));
    duckdb::PageResidency::Invalidate();
    doc_pages.prefetched.clear();
    doc_pages.faults = 0;
  };
  const auto expected = [&](irs::doc_id_t min) {
    return static_cast<size_t>(absl::c_count_if(docs, [&](const Doc& doc) {
      return doc.first >= min && doc.first < min + kWindow;
    }));
  };
  const auto counted = [&](auto& leaf, irs::doc_id_t min) {
    std::vector<uint32_t> counts(kWindow);
    leaf.Count(min, min + kWindow, counts.data());
    return static_cast<size_t>(absl::c_count(counts, 1U));
  };

  irs::detail::PostingCount<duckdb::MemoryReader> lander{meta, doc_in.get(),
                                                         kFreq, true, true};
  ASSERT_NO_FATAL_FAILURE(drop());
  const auto index_from = ((meta.doc_start + meta.doc_delta) / page + 1) * page;
  ASSERT_LT(index_from + page, doc_in->GetSize());
  ASSERT_NO_FATAL_FAILURE(
    doc_pages.Drop(index_from, doc_in->GetSize() - index_from));
  const auto far = docs[600 * block + 3].first;
  EXPECT_EQ(expected(far), counted(lander, far));
  EXPECT_EQ(0, doc_pages.faults);
  EXPECT_FALSE(doc_pages.prefetched.empty());
  EXPECT_TRUE(absl::c_any_of(doc_pages.prefetched,
                             [&](const tests::PrefetchRange& range) {
                               return range.offset < index_from &&
                                      index_from < range.offset + range.size;
                             }));

  irs::detail::PostingCount<duckdb::MemoryReader> walker{meta, doc_in.get(),
                                                         kFreq, true, true};
  ASSERT_NO_FATAL_FAILURE(drop());
  const auto first = docs.front().first;
  EXPECT_EQ(expected(first), counted(walker, first));
  EXPECT_EQ(0, doc_pages.faults);
  EXPECT_TRUE(doc_pages.prefetched.empty());
}

TEST_P(Format15TestCase, APrunedReaderReadsTheCompetitiveBlocksItHinted) {
  static constexpr size_t kCount = 256 * 1024;
  static constexpr uint32_t kThreshold = 100;
  const auto docs = GenerateDocs(kCount, 60.f, 10.f, 1);
  FreqScorer scorer;
  auto dir = get_directory(*this);
  ASSERT_NE(nullptr, dir);
  auto [meta, reader, records] = WriteReadMeta(*dir, docs, &scorer, kFreq);
  ASSERT_NE(nullptr, reader);

  tests::ScriptedFileSystem fs{dir->Fs()};
  irs::PostingsReader scripted;
  scripted.Open({
    .doc = fs.OpenInputFile(
      fs.JoinPath(dir->Root(),
                  irs::FileName("segment_name", irs::PostingsWriter::kDocExt)),
      duckdb::MappedFileAccess::RANDOM),
  });
  ASSERT_NE(nullptr, fs.mapped);
  auto& doc_pages = *fs.mapped;
  const auto page = static_cast<uint64_t>(::sysconf(_SC_PAGESIZE));
  const auto from = (meta.doc_start / page + 2) * page;
  const auto to = (meta.doc_start + meta.doc_delta) / page * page;
  ASSERT_LT(from + 16 * page, to);
  ASSERT_NO_FATAL_FAILURE(doc_pages.Drop(from, to - from));
  duckdb::PageResidency::Invalidate();
  doc_pages.prefetched.clear();

  irs::FieldMeta field_meta;
  field_meta.index_features = kFreq;
  MockPostingsField field{field_meta, scripted.Handles(), true, docs.size()};
  const auto k = static_cast<uint32_t>(docs.size() + 1);
  TestFetcher fetcher;
  irs::PlanMemory memory{TestAlloc().Budget()};
  auto root = MakePruned(memory, field, meta, scorer, fetcher, k);
  ASSERT_NE(nullptr, root);
  std::atomic<irs::score_t> score_threshold{
    static_cast<irs::score_t>(kThreshold)};
  std::vector<irs::ScoreDoc> hits(k);
  irs::LoserScoreCollector collector{score_threshold, hits, TestAlloc()};
  root->Run(irs::doc_limits::min(), irs::doc_limits::eof(), collector);

  Docs expected;
  for (const auto& doc : docs) {
    if (static_cast<irs::score_t>(doc.second) > score_threshold) {
      expected.emplace_back(doc);
    }
  }
  hits.resize(collector.AcceptedCount());
  absl::c_sort(
    hits, [](const auto& lhs, const auto& rhs) { return lhs.doc < rhs.doc; });
  ASSERT_EQ(expected.size(), hits.size());
  for (size_t i = 0; i != hits.size(); ++i) {
    ASSERT_EQ(expected[i].first, hits[i].doc);
  }
  EXPECT_EQ(0, doc_pages.faults);
  EXPECT_FALSE(doc_pages.prefetched.empty());
}

TEST_P(Format15TestCase, AFillReaderHintsTheBlocksOfTheWindowItLandsIn) {
  static constexpr size_t kBlocks = 2048;
  static constexpr auto kWindow = irs::detail::kWindowDocs;
  const size_t block = GetPostingsBlockSize();
  const auto docs = GenerateDocs(kBlocks * block, 8.f, 1.f, 2);
  FreqScorer scorer;
  auto dir = get_directory(*this);
  ASSERT_NE(nullptr, dir);
  auto [meta, reader, records] = WriteReadMeta(*dir, docs, &scorer, kFreq);
  ASSERT_NE(nullptr, reader);

  tests::ScriptedFileSystem fs{dir->Fs()};
  const auto doc_in = fs.OpenInputFile(
    fs.JoinPath(dir->Root(),
                irs::FileName("segment_name", irs::PostingsWriter::kDocExt)),
    duckdb::MappedFileAccess::RANDOM);
  ASSERT_NE(nullptr, fs.mapped);
  auto& doc_pages = *fs.mapped;
  const auto page = static_cast<uint64_t>(::sysconf(_SC_PAGESIZE));
  const auto from = (meta.doc_start / page + 2) * page;
  const auto to = (meta.doc_start + meta.doc_delta) / page * page;
  ASSERT_LT(from + 16 * page, to);
  const auto expected = [&](irs::doc_id_t min) {
    return static_cast<size_t>(absl::c_count_if(docs, [&](const Doc& doc) {
      return doc.first >= min && doc.first < min + kWindow;
    }));
  };
  const auto filled = [&](auto& leaf, irs::doc_id_t min) {
    std::vector<uint64_t> mask(irs::detail::kWindowWords);
    leaf.FillOr(min, min + kWindow, mask.data());
    size_t bits = 0;
    for (const auto word : mask) {
      bits += static_cast<size_t>(std::popcount(word));
    }
    return bits;
  };

  const auto drop = [&] {
    ASSERT_NO_FATAL_FAILURE(doc_pages.Drop(from, to - from));
    duckdb::PageResidency::Invalidate();
    doc_pages.prefetched.clear();
    doc_pages.faults = 0;
  };
  const auto asked_window = [&] {
    return !doc_pages.prefetched.empty() &&
           absl::c_all_of(doc_pages.prefetched,
                          [](const tests::PrefetchRange& range) {
                            return range.size < duckdb::InputFile::HINT_CHUNK;
                          });
  };

  irs::detail::PostingFill<duckdb::MemoryReader> fill{meta, doc_in.get(), kFreq,
                                                      true, true};
  const auto loads = docs[300 * block + 3].first;
  ASSERT_EQ(expected(loads), filled(fill, loads));
  ASSERT_NO_FATAL_FAILURE(drop());
  const auto far = docs[1200 * block + 3].first;
  EXPECT_EQ(expected(far), filled(fill, far));
  EXPECT_EQ(0, doc_pages.faults);
  EXPECT_TRUE(asked_window());

  ASSERT_NO_FATAL_FAILURE(drop());
  const irs::doc_id_t candidates[]{
    docs[1300 * block + 5].first, docs[1400 * block + 7].first + 1,
    docs[1500 * block + 9].first, docs[1600 * block].first};
  irs::doc_id_t kept[std::size(candidates)];
  ASSERT_EQ(3, fill.Keep(candidates, std::size(candidates), kept));
  EXPECT_EQ(candidates[0], kept[0]);
  EXPECT_EQ(candidates[2], kept[1]);
  EXPECT_EQ(candidates[3], kept[2]);
  EXPECT_EQ(0, doc_pages.faults);
  EXPECT_FALSE(doc_pages.prefetched.empty());

  irs::detail::PostingFill<duckdb::MemoryReader> fresh{meta, doc_in.get(),
                                                       kFreq, true, true};
  ASSERT_NO_FATAL_FAILURE(drop());
  const auto farther = docs[1700 * block + 3].first;
  EXPECT_EQ(expected(farther), filled(fresh, farther));
  EXPECT_EQ(0, doc_pages.faults);
  EXPECT_TRUE(asked_window());
}

TEST_P(Format15TestCase, AHintPastTheEndOfAListStopsAtItsLastBlock) {
  const size_t block = GetPostingsBlockSize();
  const auto page = static_cast<uint64_t>(::sysconf(_SC_PAGESIZE));
  FreqScorer scorer;
  auto dir = get_directory(*this);
  ASSERT_NE(nullptr, dir);
  tests::ScriptedFileSystem fs{dir->Fs()};
  const auto open = [&](std::string_view ext) {
    return fs.OpenInputFile(
      fs.JoinPath(dir->Root(), irs::FileName("segment_name", ext)),
      duckdb::MappedFileAccess::RANDOM);
  };
  for (size_t blocks = 64;; ++blocks) {
    ASSERT_LT(blocks, 128U);
    const auto docs = GenerateDocs(blocks * block, 8.f, 1.f, 100);
    auto [meta, reader, records] = WriteReadMeta(*dir, docs, &scorer, kPos);
    ASSERT_NE(nullptr, reader);
    const auto pos_in = open(irs::PostingsWriter::kPosExt);
    const auto doc_in = open(irs::PostingsWriter::kDocExt);
    ASSERT_NE(nullptr, fs.mapped);
    auto& doc_pages = *fs.mapped;
    irs::detail::PostingPos<duckdb::MemoryReader, true> follower{
      meta, doc_in.get(), kPos, *pos_in, nullptr};
    ASSERT_EQ(docs.front().first, follower.Next());
    const auto* index = follower.Blocks();
    ASSERT_NE(nullptr, index);
    const auto last_block = meta.doc_start + index->End(index->Size() - 2);
    const auto list_end = meta.doc_start + meta.doc_delta;
    const auto index_page = list_end / page * page;
    if (last_block >= index_page) {
      continue;
    }
    const auto from = (meta.doc_start / page + 1) * page;
    ASSERT_LE(from, last_block);
    ASSERT_NO_FATAL_FAILURE(doc_pages.Drop(from, index_page - from));
    duckdb::PageResidency::Invalidate();
    doc_pages.prefetched.clear();

    const auto target = docs[docs.size() - 2].first;
    const auto last = docs.back().first;
    const irs::detail::DocSpan past_the_end[]{
      {.first = target, .last = last + 1},
      {.first = last + 2, .last = last + 3},
    };
    ASSERT_TRUE(follower.HintSpans(past_the_end));
    EXPECT_TRUE(absl::c_any_of(doc_pages.prefetched,
                               [&](const tests::PrefetchRange& range) {
                                 return range.offset <= last_block &&
                                        last_block < range.offset + range.size;
                               }));
    EXPECT_TRUE(absl::c_all_of(doc_pages.prefetched,
                               [&](const tests::PrefetchRange& range) {
                                 return range.offset + range.size <= list_end;
                               }));
    ASSERT_EQ(target, follower.Seek(target));
    EXPECT_EQ(0, doc_pages.faults);
    return;
  }
}

TEST_P(Format15TestCase, AReaderThatReadNothingYetHintsFromItsFirstBlock) {
  static constexpr size_t kBlocks = 1024;
  const size_t block = GetPostingsBlockSize();
  const auto docs = GenerateDocs(kBlocks * block, 8.f, 1.f, 100);
  FreqScorer scorer;
  auto dir = get_directory(*this);
  ASSERT_NE(nullptr, dir);
  auto [meta, reader, records] = WriteReadMeta(*dir, docs, &scorer, kPos);
  ASSERT_NE(nullptr, reader);

  tests::ScriptedFileSystem fs{dir->Fs()};
  const auto open = [&](std::string_view ext) {
    return fs.OpenInputFile(
      fs.JoinPath(dir->Root(), irs::FileName("segment_name", ext)),
      duckdb::MappedFileAccess::RANDOM);
  };
  const auto pos_in = open(irs::PostingsWriter::kPosExt);
  ASSERT_NE(nullptr, fs.mapped);
  auto& pos_pages = *fs.mapped;
  const auto doc_in = open(irs::PostingsWriter::kDocExt);
  auto& doc_pages = *fs.mapped;
  irs::detail::PostingPos<duckdb::MemoryReader, true> fresh{
    meta, doc_in.get(), kPos, *pos_in, nullptr};

  const auto page = static_cast<uint64_t>(::sysconf(_SC_PAGESIZE));
  const auto from = meta.doc_start / page * page;
  const auto to = (meta.doc_start + meta.doc_delta) / page * page;
  ASSERT_LT(from + 16 * page, to);
  ASSERT_NO_FATAL_FAILURE(doc_pages.Drop(from, to - from));
  ASSERT_NO_FATAL_FAILURE(
    pos_pages.Drop(meta.pos_start, pos_in->GetSize() - meta.pos_start));
  duckdb::PageResidency::Invalidate();

  const auto near = docs[block / 2];
  const auto far = docs[600 * block + 5];
  const irs::detail::DocSpan spans[]{
    {.first = near.first, .last = near.first},
    {.first = far.first, .last = far.first},
  };
  ASSERT_TRUE(fresh.HintSpans(spans));
  const auto positions = [&] {
    uint32_t count = 0;
    for (auto& pos = fresh.Positions(); pos.next();) {
      ++count;
    }
    return count;
  };
  ASSERT_EQ(near.first, fresh.Seek(near.first));
  EXPECT_EQ(near.second, positions());
  ASSERT_EQ(far.first, fresh.Seek(far.first));
  EXPECT_EQ(far.second, positions());
  EXPECT_EQ(0, doc_pages.faults);
  EXPECT_EQ(0, pos_pages.faults);
}

TEST_P(Format15TestCase, AReaderOfAListWithoutABlockIndexHintsNothing) {
  const auto docs = GenerateDocs(GetPostingsBlockSize() / 2, 8.f, 1.f, 100);
  FreqScorer scorer;
  auto dir = get_directory(*this);
  ASSERT_NE(nullptr, dir);
  auto [meta, reader, records] = WriteReadMeta(*dir, docs, &scorer, kPos);
  ASSERT_NE(nullptr, reader);

  tests::ScriptedFileSystem fs{dir->Fs()};
  const auto open = [&](std::string_view ext) {
    return fs.OpenInputFile(
      fs.JoinPath(dir->Root(), irs::FileName("segment_name", ext)),
      duckdb::MappedFileAccess::RANDOM);
  };
  const auto pos_in = open(irs::PostingsWriter::kPosExt);
  ASSERT_NE(nullptr, fs.mapped);
  auto& pos_pages = *fs.mapped;
  const auto doc_in = open(irs::PostingsWriter::kDocExt);
  auto& doc_pages = *fs.mapped;
  irs::detail::PostingPos<duckdb::MemoryReader, true> leaf{
    meta, doc_in.get(), kPos, *pos_in, nullptr};
  ASSERT_EQ(nullptr, leaf.Blocks());
  doc_pages.prefetched.clear();
  pos_pages.prefetched.clear();

  const irs::detail::DocSpan spans[]{
    {.first = docs[10].first, .last = docs[20].first},
  };
  EXPECT_FALSE(leaf.HintSpans(spans));
  EXPECT_TRUE(doc_pages.prefetched.empty());
  EXPECT_TRUE(pos_pages.prefetched.empty());
  ASSERT_EQ(docs[10].first, leaf.Seek(docs[10].first));
}

TEST_P(Format15TestCase, LongPostingsStressNone) {
  AssertLongPostingsStress(kNone, kNone, 0, 1);
}

TEST_P(Format15TestCase, LongPostingsStressNoneOfOffs) {
  AssertLongPostingsStress(kOffs, kNone, 0, 1);
}

TEST_P(Format15TestCase, LongPostingsStressFreq) {
  AssertLongPostingsStress(kFreq, kFreq, 0, 1);
}

TEST_P(Format15TestCase, LongPostingsStressPos0) {
  AssertLongPostingsStress(kPos, kPos, 0, 4);
}

TEST_P(Format15TestCase, LongPostingsStressPos1) {
  AssertLongPostingsStress(kPos, kPos, 1, 4);
}

TEST_P(Format15TestCase, LongPostingsStressPos2) {
  AssertLongPostingsStress(kPos, kPos, 2, 4);
}

TEST_P(Format15TestCase, LongPostingsStressPos3) {
  AssertLongPostingsStress(kPos, kPos, 3, 4);
}

TEST_P(Format15TestCase, LongPostingsStressOffs0) {
  AssertLongPostingsStress(kOffs, kOffs, 0, 4);
}

TEST_P(Format15TestCase, LongPostingsStressOffs1) {
  AssertLongPostingsStress(kOffs, kOffs, 1, 4);
}

TEST_P(Format15TestCase, LongPostingsStressOffs2) {
  AssertLongPostingsStress(kOffs, kOffs, 2, 4);
}

TEST_P(Format15TestCase, LongPostingsStressOffs3) {
  AssertLongPostingsStress(kOffs, kOffs, 3, 4);
}

TEST_P(Format15TestCase, MediumPostings) {
  static constexpr size_t kCount = 319;
  ASSERT_TRUE(kCount > GetPostingsBlockSize());
  const auto docs = GenerateDocs(kCount, 50.f, 13.f, 1);

  AssertStressPostings(docs);
}

TEST_P(Format15TestCase, LongPostings) {
  if (!std::getenv("SDB_LONG_TESTS")) {
    GTEST_SKIP() << "too long for a PR run: test.py --long-tests runs it";
  }
  static constexpr size_t kCount = 10000;
  const auto docs = GenerateDocs(kCount, 50.f, 13.f, 1);

  AssertStressPostings(docs);
}

TEST_P(Format15TestCase, VeryLongPostings) {
  if (!std::getenv("SDB_LONG_TESTS")) {
    GTEST_SKIP() << "too long for a PR run: test.py --long-tests runs it";
  }
  static constexpr size_t kCount = size_t{1} << 15;
  const auto docs = GenerateDocs(kCount, 1000.f, 20.f, 2);

  AssertStressPostings(docs);
}

INSTANTIATE_TEST_SUITE_P(Format15Test, Format15TestCase, kTestValues,
                         Format15TestCase::to_string);

}  // namespace
