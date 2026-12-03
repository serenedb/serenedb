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

#include <atomic>
#include <cmath>
#include <limits>
#include <utility>
#include <vector>

#include "iresearch/search/top/root.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::top {

class Seeded : public Root {
 public:
  Seeded(uint32_t k, Root::ptr exact, Root::ptr main) noexcept
    : _k{k}, _exact{std::move(exact)}, _main{std::move(main)} {}

  void Run(doc_id_t min, doc_id_t max, LoserScoreCollector& collector) final {
    if (!_seeded) {
      _seeded = true;
      Start(collector);
    }
    if (!_final) {
      _main->Run(min, max, collector);
      return;
    }
    for (const auto& hit : _hits) {
      if (min <= hit.doc && hit.doc < max) {
        collector.Add(hit.score, hit.doc);
      }
    }
  }

 private:
  void Start(LoserScoreCollector& collector) {
    std::atomic<score_t> threshold{std::numeric_limits<score_t>::lowest()};
    _hits.resize(_k);
    LoserScoreCollector exact{threshold, _hits};
    _exact->Run(doc_limits::kMin, doc_limits::kEOF, exact);
    if (exact.AcceptedCount() == _k) {
      const auto kth = exact.ScoreThreshold();
      if (kth > _exact->OutsideMax()) {
        _final = true;
        return;
      }
      collector.Seed(kth - std::abs(kth) * 0x1p-20f);
    }
    _hits = {};
  }

  uint32_t _k;
  Root::ptr _exact;
  Root::ptr _main;
  std::vector<ScoreDoc> _hits;
  bool _seeded = false;
  bool _final = false;
};

}  // namespace irs::top
