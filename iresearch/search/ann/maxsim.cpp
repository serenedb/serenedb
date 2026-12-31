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

#include "iresearch/search/ann/maxsim.hpp"

#include <absl/algorithm/container.h>
#include <roaring/bitset_util.h>

#include <algorithm>
#include <cmath>
#include <iterator>
#include <limits>
#include <optional>
#include <vector>

#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/ann/exact_scan.hpp"
#include "iresearch/search/bitset/lazy.hpp"
#include "iresearch/search/match/vector_slots.hpp"
#include "iresearch/utils/containers/empty_for.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/sort/select.hpp"

namespace irs::ann {
namespace {

constexpr uint64_t kCompareCost = 128;
constexpr uint64_t kDecodeCost = 16;

}  // namespace

std::vector<doc_id_t> NullVectors(const AnnEntries& entries,
                                  std::span<const doc_id_t> docs,
                                  const score_t* scores) {
  std::vector<doc_id_t> rows;
  if (!entries.InvalidRows().empty()) {
    for (size_t i = 0; i < docs.size(); ++i) {
      if (std::isnan(scores[i]) && entries.Invalid(docs[i])) {
        rows.push_back(docs[i]);
      }
    }
  }
  return rows;
}

void MaxSimCandidates::ScoreRows(uint32_t d, const SegmentView& segment,
                                 const AnnEntries& entries,
                                 detail::LazyBitset& admitted, size_t rows,
                                 std::span<const float> vectors,
                                 std::span<const uint32_t> group_ends) {
  SDB_IF_FAILURE("irs::MaxSimScoresEveryRow") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  detail::RawVectorReader reader{entries.Vectors(), segment.Base().Reader(), d};
  reader.SetMaxSim({}, entries);
  _bounds.resize(rows * group_ends.size());
  size_t row = 0;
  for (auto doc = admitted.Probe(doc_limits::kMin); !doc_limits::eof(doc);
       doc = admitted.Probe(doc + 1)) {
    if (entries.First(doc) == entries.End(doc)) {
      continue;
    }
    size_t first = 0;
    for (size_t group = 0; group < group_ends.size(); ++group) {
      const auto end = size_t{group_ends[group]} * d;
      const auto score =
        reader.MaxSim(doc, vectors.subspan(first, end - first));
      _bounds[group * rows + row] = {
        .doc = doc,
        .upper =
          std::isnan(score) ? std::numeric_limits<score_t>::lowest() : score,
        .exact = true,
      };
      first = end;
    }
    ++row;
  }
  SDB_ASSERT(row == rows);
  for (size_t group = 0; group < group_ends.size(); ++group) {
    _group_first[group + 1] = (group + 1) * rows;
  }
}

void MaxSimCandidates::Search(uint32_t d, const SegmentView& segment,
                              const PrepareContext& ctx,
                              const VectorFilterOptions& opts, uint32_t effort,
                              std::span<const float> vectors,
                              std::span<const uint32_t> group_ends) {
  SDB_ASSERT(d != 0 && vectors.size() % d == 0);
  SDB_ASSERT(opts.maxsim_depth != 0);
  _bounds.clear();
  _null_vectors.clear();
  _group_first.assign(group_ends.size() + 1, 0);
  const auto* entries = segment.Base().Reader().Entries(opts.column_id);
  QueryBuilder::ptr inner;
  if (!entries || entries->Count() == 0 || vectors.empty() ||
      !PrepareInnerFilter(opts.inner, segment, ctx, inner)) {
    return;
  }
  const auto count = static_cast<uint32_t>(vectors.size() / d);
  SDB_ASSERT(!group_ends.empty() && group_ends.back() == count);
  uint64_t rows = 0;
  uint64_t held = 0;
  std::optional<detail::LazyBitset> admitted;
  std::optional<detail::BitsetStorage> token_mask;
  if (inner) {
    admitted.emplace(detail::MakeDocSet(inner.get(), segment.Docs()));
    token_mask.emplace(entries->Count());
    auto* words = token_mask->Words();
    for (auto doc = admitted->Probe(doc_limits::kMin); !doc_limits::eof(doc);
         doc = admitted->Probe(doc + 1)) {
      const auto first = entries->First(doc);
      const auto end = entries->End(doc);
      roaring::internal::bitset_set_range(words, first, end);
      rows += first != end;
      held += end - first;
    }
  }
  absl::c_copy_if(
    entries->InvalidRows(), std::back_inserter(_null_vectors),
    [&](doc_id_t doc) { return !admitted || admitted->Contains(doc); });
  const TokenRows tokens{*entries, token_mask ? token_mask->Words() : nullptr};
  const QueryBatch batch{.vectors = vectors, .d = d, .tokens = &tokens};
  const auto collectors = _tokens.Reset(count, opts.maxsim_depth,
                                        std::numeric_limits<score_t>::lowest());
  bool by_row = false;
  SearchBatch(
    segment, ctx, opts, batch, effort, collectors,
    [&](uint64_t scored, uint32_t record_size) {
      const uint64_t wanted = uint64_t{count} * opts.maxsim_depth;
      const auto found = static_cast<double>(held) *
                         static_cast<double>(scored) / entries->Count();
      const auto decoded =
        std::max(rows * detail::kVectorDecodeFloats, held * d);
      const auto row_cost = decoded * kDecodeCost +
                            held * count * (d * sizeof(float) + kCompareCost);
      by_row = rows != 0 && found < 2.0 * static_cast<double>(wanted) &&
               row_cost < scored * (record_size + kCompareCost) &&
               (group_ends.size() == 1 || rows * group_ends.size() <= wanted);
      return !by_row;
    });
  if (by_row) {
    ScoreRows(d, segment, *entries, *admitted, rows, vectors, group_ends);
    return;
  }
  size_t group = 0;
  uint32_t first = 0;
  for (const auto end : group_ends) {
    containers::EmptyFor(_reached, _reached.size());
    score_t base = 0;
    uint32_t incomplete = 0;
    for (auto v = first; v < end; ++v) {
      auto& collector = collectors[v];
      auto hits = collector.Flush();
      const bool complete = hits.size() >= collector.K();
      if (hits.size() > collector.K()) {
        ordering::Select(hits.data(), hits.size(), collector.K(),
                         [](const ScoreDoc& a, const ScoreDoc& b) {
                           return a.score != b.score ? a.score > b.score
                                                     : a.doc < b.doc;
                         });
        hits = hits.first(collector.K());
      }
      score_t lowest = std::numeric_limits<score_t>::max();
      containers::EmptyFor(_best, hits.size());
      for (const auto& hit : hits) {
        lowest = std::min(lowest, hit.score);
        for (const auto doc : entries->RowsOf(hit.doc)) {
          if (admitted && !admitted->Contains(doc)) {
            continue;
          }
          auto [it, inserted] = _best.try_emplace(doc, hit.score);
          if (!inserted) {
            it->second = std::max(it->second, hit.score);
          }
        }
      }
      if (!complete) {
        lowest = 0;
        ++incomplete;
      }
      base += lowest;
      for (const auto& [doc, score] : _best) {
        auto& row = _reached[doc];
        row.excess += score - lowest;
        ++row.found;
        row.incomplete += !complete;
      }
    }
    const bool bounded =
      incomplete == 0 || absl::c_all_of(_reached, [&](const auto& row) {
        return row.second.incomplete == incomplete;
      });
    const auto from = _bounds.size();
    containers::ReserveMore(_bounds, _reached.size());
    for (const auto& [doc, row] : _reached) {
      _bounds.push_back({
        .doc = doc,
        .upper = bounded ? base + row.excess
                         : std::numeric_limits<score_t>::infinity(),
        .exact = bounded && row.found == end - first &&
                 opts.quant == VectorQuantization::None,
      });
    }
    absl::c_sort(
      std::span{_bounds}.subspan(from),
      [](const MaxSimBound& l, const MaxSimBound& r) { return l.doc < r.doc; });
    _group_first[++group] = _bounds.size();
    first = end;
  }
}

}  // namespace irs::ann
