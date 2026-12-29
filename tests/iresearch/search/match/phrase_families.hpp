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

#pragma once

#include <absl/algorithm/container.h>

#include <atomic>
#include <bit>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/count/root.hpp"
#include "iresearch/search/docs/root.hpp"
#include "iresearch/search/fill/node.hpp"
#include "iresearch/search/hits/root.hpp"
#include "iresearch/search/probe/node.hpp"
#include "iresearch/search/scorers/bm25.hpp"
#include "iresearch/search/scorers/column_collector.hpp"
#include "iresearch/search/top/root.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/search/filters/test_case_base.hpp"
#include "tests/iresearch/tests_param.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace tests {

inline constexpr size_t kTop = 5;

struct AnalyzedField {
  irs::field_id Id() const { return id; }

  irs::analysis::Tokenizer& GetTokens() const { return *analyzer; }

  std::string_view Value() const noexcept { return value; }

  irs::IndexFeatures GetIndexFeatures() const noexcept { return features; }

  bool Write(duckdb::WriteStream& out) const {
    out.WriteData(reinterpret_cast<const irs::byte_type*>(value.data()),
                  value.size());
    return true;
  }

  irs::analysis::Tokenizer* analyzer{};
  std::string_view value;
  irs::field_id id{};
  irs::IndexFeatures features = irs::IndexFeatures::Freq;
};

struct Families {
  uint64_t count = 0;
  std::vector<irs::doc_id_t> docs;
  std::vector<irs::doc_id_t> fill;
  std::vector<irs::doc_id_t> probe;
  std::vector<irs::doc_id_t> lead;
  std::map<irs::doc_id_t, irs::score_t> hits;
  std::map<irs::doc_id_t, irs::score_t> fill_scores;
  std::map<irs::doc_id_t, irs::score_t> probe_scores;
  std::map<irs::doc_id_t, irs::score_t> lead_scores;
  std::vector<irs::score_t> top;
  uint64_t top_total = 0;
};

inline void ExpectScores(const std::map<irs::doc_id_t, irs::score_t>& expected,
                         const std::map<irs::doc_id_t, irs::score_t>& actual) {
  ASSERT_EQ(expected.size(), actual.size());
  for (const auto& [doc, score] : expected) {
    ASSERT_TRUE(actual.contains(doc)) << doc;
    EXPECT_FLOAT_EQ(score, actual.at(doc)) << doc;
  }
}

inline void ExpectFamilies(const Families& expected, const Families& actual) {
  EXPECT_EQ(expected.count, actual.count);
  EXPECT_EQ(expected.docs, actual.docs);
  EXPECT_EQ(expected.docs, actual.fill);
  EXPECT_EQ(expected.docs, actual.probe);
  EXPECT_EQ(expected.docs, actual.lead);
  {
    SCOPED_TRACE("hits");
    ExpectScores(expected.hits, actual.hits);
  }
  {
    SCOPED_TRACE("fill");
    ExpectScores(expected.hits, actual.fill_scores);
  }
  {
    SCOPED_TRACE("probe");
    ExpectScores(expected.hits, actual.probe_scores);
  }
  {
    SCOPED_TRACE("lead");
    ExpectScores(expected.hits, actual.lead_scores);
  }
  EXPECT_EQ(expected.top_total, actual.top_total);
  ASSERT_EQ(expected.top.size(), actual.top.size());
  for (size_t i = 0; i != expected.top.size(); ++i) {
    EXPECT_FLOAT_EQ(expected.top[i], actual.top[i]) << i;
  }
}

class FamilyIndex {
 public:
  using Collect = PreparedFilter::CollectMode;

  explicit FamilyIndex(
    std::shared_ptr<IndexDir> files = MemoryDirectory(nullptr))
    : _files{std::move(files)} {}

  const tests::Reader& Reader() const noexcept { return _reader; }

  std::vector<irs::doc_id_t> Docs(const irs::Filter& filter) const {
    PreparedFilter prepared{filter, _reader};
    std::vector<irs::doc_id_t> out;
    for (size_t i = 0; i != prepared.size(); ++i) {
      auto docs = prepared.Execute(i);
      while (!irs::doc_limits::eof(docs->Next())) {
        out.push_back(Global(i, docs->Value()));
      }
    }
    return out;
  }

  std::map<irs::doc_id_t, irs::score_t> ScoresBy(
    const irs::Scorer& scorer, const irs::Filter& filter,
    Collect collect = Collect::Single) const {
    PreparedFilter prepared{filter, _reader, &scorer, nullptr, collect};
    std::map<irs::doc_id_t, irs::score_t> out;
    for (size_t i = 0; i != prepared.size(); ++i) {
      irs::ColumnArgsFetcher fetcher;
      auto docs = prepared.ExecuteScored(i, fetcher);
      auto score = docs->PrepareScore();
      while (!irs::doc_limits::eof(docs->Next())) {
        docs->FetchScoreArgs(0);
        fetcher.Fetch(docs->Value());
        irs::score_t value{};
        score.Score(&value, 1);
        out.emplace(Global(i, docs->Value()), value);
      }
    }
    return out;
  }

  std::map<irs::doc_id_t, irs::score_t> Freqs(const irs::Filter& filter) const {
    return ScoresBy(sort::FrequencyScore{}, filter);
  }

  Families Run(const irs::Filter& filter,
               const irs::Scorer& scorer = irs::BM25{},
               Collect collect = Collect::Single) const {
    Families out{.lead = Docs(filter),
                 .lead_scores = ScoresBy(scorer, filter, collect)};
    {
      PreparedFilter prepared{filter, _reader};
      for (size_t i = 0; i != prepared.size(); ++i) {
        const auto* query = prepared.Query(i);
        if (!query || irs::QueryBuilder::IsEmpty(*query)) {
          continue;
        }
        const auto end = End(i);
        out.count += query->PlanCount({})->Run(irs::doc_limits::kMin, end);

        auto docs = query->PlanDocs({});
        std::vector<irs::doc_id_t> buf(irs::detail::kWindowDocs +
                                       irs::doc_limits::kDocsSlack);
        auto fill = query->PlanFill({}, irs::ScoreMergeType::Noop);
        std::vector<uint64_t> mask(irs::detail::kWindowWords);
        for (auto min = irs::doc_limits::kMin; min < end;
             min += irs::detail::kWindowDocs) {
          const auto max = std::min(min + irs::detail::kWindowDocs, end);
          const auto n = docs->Run(min, max, buf.data());
          for (uint32_t j = 0; j != n; ++j) {
            out.docs.push_back(Global(i, buf[j]));
          }
          absl::c_fill(mask, 0);
          fill->FillOr(min, max, mask.data());
          ForEachBit(mask, min, [&](irs::doc_id_t doc) {
            out.fill.push_back(Global(i, doc));
          });
        }

        auto probe = query->PlanProbe({}, end);
        for (auto doc = irs::doc_limits::kMin; doc < end; ++doc) {
          if (probe->Probe(doc) == doc) {
            out.probe.push_back(Global(i, doc));
          }
        }
      }
    }

    PreparedFilter prepared{filter, _reader, &scorer, nullptr, collect};
    for (size_t i = 0; i != prepared.size(); ++i) {
      const auto* query = prepared.Query(i);
      if (!query || irs::QueryBuilder::IsEmpty(*query)) {
        continue;
      }
      const auto end = End(i);
      {
        irs::ColumnArgsFetcher fetcher;
        auto hits = query->PlanScored({.scorer = scorer, .fetcher = fetcher});
        std::vector<irs::doc_id_t> docs(irs::detail::kWindowDocs +
                                        irs::doc_limits::kDocsSlack);
        std::vector<irs::score_t> scores(irs::detail::kWindowDocs +
                                         irs::doc_limits::kScoresSlack);
        for (auto min = irs::doc_limits::kMin; min < end;
             min += irs::detail::kWindowDocs) {
          const auto max = std::min(min + irs::detail::kWindowDocs, end);
          const auto n = hits->Run(min, max, docs.data(), scores.data());
          for (uint32_t j = 0; j != n; ++j) {
            out.hits.emplace(Global(i, docs[j]), scores[j]);
          }
        }
      }
      {
        irs::ColumnArgsFetcher fetcher;
        auto fill = query->PlanFill({.scorer = &scorer, .fetcher = &fetcher},
                                    irs::ScoreMergeType::Sum);
        std::vector<uint64_t> mask(irs::detail::kWindowWords);
        std::vector<irs::score_t> scores(irs::detail::kWindowDocs);
        for (auto min = irs::doc_limits::kMin; min < end;
             min += irs::detail::kWindowDocs) {
          const auto max = std::min(min + irs::detail::kWindowDocs, end);
          absl::c_fill(mask, 0);
          absl::c_fill(scores, 0.f);
          fill->Fill(min, max, mask.data(), scores.data());
          ForEachBit(mask, min, [&](irs::doc_id_t doc) {
            out.fill_scores.emplace(Global(i, doc), scores[doc - min]);
          });
        }
      }
      {
        irs::ColumnArgsFetcher fetcher;
        auto probe =
          query->PlanProbe({.scorer = &scorer, .fetcher = &fetcher}, end);
        auto score = probe->PrepareScore();
        for (auto doc = irs::doc_limits::kMin; doc < end; ++doc) {
          if (probe->Probe(doc) != doc) {
            continue;
          }
          probe->FetchScoreArgs(0);
          fetcher.Fetch(doc);
          irs::score_t value{};
          score.Score(&value, 1);
          out.probe_scores.emplace(Global(i, doc), value);
        }
      }
      {
        irs::ColumnArgsFetcher fetcher;
        auto top = query->PlanTop(
          {.scorer = scorer, .fetcher = fetcher, .prune = false, .k = kTop});
        std::vector<irs::ScoreDoc> hits(kTop);
        std::atomic<irs::score_t> threshold{
          std::numeric_limits<irs::score_t>::lowest()};
        irs::LoserScoreCollector collector{threshold, hits};
        top->Run(irs::doc_limits::kMin, end, collector);
        out.top_total += collector.TotalMatches();
        for (size_t j = 0; j != collector.AcceptedCount(); ++j) {
          out.top.push_back(hits[j].score);
        }
      }
    }
    absl::c_sort(out.top, std::greater<>{});
    return out;
  }

 protected:
  void Open() { _reader = _dir.Read(); }

  std::shared_ptr<IndexDir> _files;
  IndexDir& _dir = *_files;

 private:
  irs::doc_id_t End(size_t segment) const {
    return static_cast<irs::doc_id_t>((_reader)[segment].Docs());
  }

  irs::doc_id_t Global(size_t segment, irs::doc_id_t doc) const {
    irs::doc_id_t base = 0;
    for (size_t i = 0; i != segment; ++i) {
      base += static_cast<irs::doc_id_t>((_reader)[i].Docs());
    }
    return base + doc;
  }

  template<typename Visit>
  static void ForEachBit(std::span<const uint64_t> mask, irs::doc_id_t base,
                         Visit&& visit) {
    for (size_t w = 0; w != mask.size(); ++w) {
      for (auto bits = mask[w]; bits; bits = irs::PopBit(bits)) {
        visit(base +
              static_cast<irs::doc_id_t>(w * 64 + std::countr_zero(bits)));
      }
    }
  }

  tests::Reader _reader;
};

}  // namespace tests
