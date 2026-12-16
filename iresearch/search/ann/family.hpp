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

#include <algorithm>
#include <array>
#include <cstring>
#include <span>
#include <utility>

#include "iresearch/search/ann/root.hpp"
#include "iresearch/search/detail/column_collector.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/lead/two_phase.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::ann {

template<typename Node>
class Walk final : public Root {
  static constexpr bool kSpreads =
    requires(const Node& node) { node.Spreads(); };

 public:
  static constexpr uint32_t kRun = 2048;

  template<typename... Args>
  Walk(detail::TableFilter* table, ColumnArgsFetcher& fetcher, Args&&... args)
    : _fetcher{fetcher}, _table{table}, _node{std::forward<Args>(args)...} {
    _score = _node.PrepareScore();
  }

  void Run(Collector& collector) final {
    ABSL_CACHELINE_ALIGNED doc_id_t docs[kScoreBlock];
    ABSL_CACHELINE_ALIGNED score_t scores[kScoreBlock];
    Staged staged;
    uint32_t batch = 0;
    for (auto doc = _node.Seek(doc_limits::min()); !doc_limits::eof(doc);
         doc = _node.Next()) {
      docs[batch] = doc;
      _node.FetchScoreArgs(batch);
      if (++batch == kScoreBlock) {
        FetchAndScoreBlock(_fetcher, _score, docs, scores);
        Stage(collector, staged, docs, scores, kScoreBlock);
        batch = 0;
      }
    }
    if (batch != 0) {
      FetchAndScore(_fetcher, _score, docs, scores, batch);
      Stage(collector, staged, docs, scores, batch);
    }
    if (staged.size != 0) {
      Drain(collector, staged);
    }
  }

 private:
  struct Staged {
    std::array<doc_id_t, kRun> docs;
    std::array<score_t, kRun> scores;
    std::array<score_t, kRun> spreads;
    std::array<doc_id_t, kRun> all;
    uint32_t size = 0;
  };

  void Stage(Collector& collector, Staged& staged,
             const doc_id_t* IRS_RESTRICT docs,
             const score_t* IRS_RESTRICT scores, uint32_t n) {
    std::memcpy(staged.docs.data() + staged.size, docs, n * sizeof(doc_id_t));
    std::memcpy(staged.scores.data() + staged.size, scores,
                n * sizeof(score_t));
    if constexpr (kSpreads) {
      std::memcpy(staged.spreads.data() + staged.size, _node.Spreads(),
                  n * sizeof(score_t));
    } else {
      std::fill_n(staged.spreads.data() + staged.size, n, score_t{0});
    }
    staged.size += n;
    if (staged.size + kScoreBlock > kRun) {
      Drain(collector, staged);
    }
  }

  void Drain(Collector& collector, Staged& staged) {
    auto n = std::exchange(staged.size, 0);
    if (_table) {
      std::memcpy(staged.all.data(), staged.docs.data(), n * sizeof(doc_id_t));
      const auto live =
        _table->Narrow(staged.docs.data(), staged.scores.data(), n);
      for (uint32_t i = 0, j = 0; j < live; ++i) {
        if (staged.all[i] == staged.docs[j]) {
          staged.spreads[j++] = staged.spreads[i];
        }
      }
      n = live;
    }
    collector.Append(staged.docs.data(), staged.scores.data(),
                     staged.spreads.data(), n);
  }

  ColumnArgsFetcher& _fetcher;
  detail::TableFilter* _table;
  Node _node;
  ScoreFunction _score;
};

struct Family {
  using Result = Root::ptr;
  using ScoredContext = Context;

  template<typename Slots>
  using TwoPhaseScored = lead::TwoPhaseScored<Slots>;

  static detail::ScoredCtx Scoring(const Context& ctx) noexcept {
    return ScoredOf(ctx);
  }

  static PlanMemory& MemoryOf(const Context& ctx) noexcept {
    return ctx.memory;
  }

  template<typename Node, typename... Args>
  static Result Scored(const Context& ctx, Args&&... args) {
    return MakeArenaUnique<Walk<Node>>(ctx.memory, ctx.table, ctx.fetcher,
                                       std::forward<Args>(args)...);
  }
};

Root::ptr MakeEmpty(PlanMemory& memory);

Root::ptr MakeRoot(const QueryBuilder& query, const Context& ctx);

}  // namespace irs::ann
