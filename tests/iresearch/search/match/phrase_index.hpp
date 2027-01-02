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
#include <absl/strings/str_split.h>

#include <atomic>
#include <functional>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/utils/string/term_view.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/insert_field.hpp"
#include "tests/iresearch/search/filters/test_case_base.hpp"
#include "tests/iresearch/search/match/phrase_families.hpp"
#include "tests/iresearch/tests_param.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace tests {

inline constexpr irs::field_id kField = 3;

inline irs::bytes_view Bytes(std::string_view text) {
  return irs::ViewCast<irs::byte_type>(text);
}

class SpacedWords final : public irs::analysis::TypedTokenizer<SpacedWords> {
 public:
  SpacedWords() noexcept : TypedTokenizer{irs::TokenTraits{}} {}

  static constexpr std::string_view type_name() noexcept {
    return "test_spaced_words";
  }

  template<irs::TokenLayout L>
  bool DoFill(duckdb::string_t raw, irs::TokenSink& sink) {
    const std::string_view data{raw.GetData(), raw.GetSize()};
    for (const auto word : absl::StrSplit(data, ' ', absl::SkipEmpty())) {
      sink.Emit<L>(irs::MakeTermView(word));
    }
    return true;
  }
};

class PositionalIndex : public FamilyIndex {
 public:
  PositionalIndex(std::span<const std::string> docs, const irs::Scorer& scorer,
                  std::shared_ptr<IndexDir> files = MemoryDirectory(nullptr))
    : FamilyIndex{std::move(files)} {
    auto writer = _dir.Session(IndexOptions{.scorer = &scorer});
    SpacedWords words;
    AnalyzedField field{.analyzer = &words,
                        .id = kField,
                        .features = irs::IndexFeatures::Freq |
                                    irs::IndexFeatures::Pos |
                                    irs::IndexFeatures::Norm};
    for (const auto& text : docs) {
      field.value = text;
      auto doc = writer.Insert();
      EXPECT_TRUE(InsertField(doc, field));
    }
    _dir.Commit(writer);
    Open();
  }
};

struct Top {
  std::vector<irs::score_t> scores;
  uint64_t reached = 0;
};

inline Top TopOf(const PositionalIndex& index, const irs::Filter& filter,
                 const irs::Scorer& scorer, bool prune) {
  PreparedFilter prepared{filter, index.Reader(), &scorer};
  std::vector<irs::ScoreDoc> hits(kTop);
  std::atomic<irs::score_t> threshold{
    std::numeric_limits<irs::score_t>::lowest()};
  irs::LoserScoreCollector collector{threshold, hits};
  for (size_t i = 0; i != prepared.size(); ++i) {
    const auto* query = prepared.Query(i);
    if (!query || irs::QueryBuilder::IsEmpty(*query)) {
      continue;
    }
    collector.SetSegment(static_cast<uint32_t>(i));
    irs::ColumnArgsFetcher fetcher;
    auto top = query->PlanTop({.scorer = scorer,
                               .fetcher = fetcher,
                               .prune = prune,
                               .bounds = prune,
                               .k = static_cast<uint32_t>(kTop)});
    top->Run(irs::doc_limits::kMin, irs::doc_limits::kEOF, collector);
  }
  Top out{.reached = collector.TotalMatches()};
  for (size_t j = 0; j != collector.AcceptedCount(); ++j) {
    out.scores.push_back(hits[j].score);
  }
  absl::c_sort(out.scores, std::greater<>{});
  return out;
}

}  // namespace tests
