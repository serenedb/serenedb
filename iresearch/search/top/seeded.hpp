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

#include <absl/functional/any_invocable.h>

#include <atomic>
#include <cmath>
#include <limits>
#include <utility>
#include <vector>

#include "iresearch/search/top/root.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::top {

struct SeedRest {
  Root::ptr root;
  bool covers_exact = false;
};

class Seeded : public Root {
 public:
  using MakeRest = absl::AnyInvocable<SeedRest()>;

  Seeded(uint32_t k, Root::ptr exact, MakeRest make_rest) noexcept
    : _k{k}, _exact{std::move(exact)}, _make_rest{std::move(make_rest)} {}

  void Run(doc_id_t min, doc_id_t max, LoserScoreCollector& collector) final {
    if (!_seeded) {
      _seeded = true;
      Start();
    }
    if (!_final && !_rest.root) {
      _rest = _make_rest();
      SDB_ASSERT(_rest.root);
    }
    if (_final || !_rest.covers_exact) {
      for (const auto& hit : _hits) {
        if (min <= hit.doc && hit.doc < max) {
          collector.Add(hit.score, hit.doc);
        }
      }
    }
    if (_final) {
      return;
    }
    collector.Seed(_threshold);
    _rest.root->Run(min, max, collector);
  }

 private:
  void Start() {
    std::atomic<score_t> threshold{std::numeric_limits<score_t>::lowest()};
    _hits.resize(_k);
    LoserScoreCollector exact{threshold, _hits};
    _exact->Run(doc_limits::kMin, doc_limits::kEOF, exact);
    _hits.resize(exact.AcceptedCount());
    if (_hits.size() != _k) {
      return;
    }
    const auto kth = exact.ScoreThreshold();
    _final = kth > _exact->OutsideMax();
    _threshold = kth - std::abs(kth) * 0x1p-20f;
  }

  uint32_t _k;
  Root::ptr _exact;
  MakeRest _make_rest;
  SeedRest _rest;
  TrackedVector<ScoreDoc> _hits;
  score_t _threshold = std::numeric_limits<score_t>::lowest();
  bool _seeded = false;
  bool _final = false;
};

class ThresholdSeeded : public Root {
 public:
  using MakeSeed = absl::AnyInvocable<score_t()>;

  ThresholdSeeded(Root::ptr root, MakeSeed make_seed) noexcept
    : _root{std::move(root)}, _make_seed{std::move(make_seed)} {}

  void Run(doc_id_t min, doc_id_t max, LoserScoreCollector& collector) final {
    if (_make_seed) {
      const auto kth = _make_seed();
      _make_seed = nullptr;
      if (kth != std::numeric_limits<score_t>::lowest()) {
        _threshold = kth - std::abs(kth) * 0x1p-20f;
      }
    }
    collector.Seed(_threshold);
    _root->Run(min, max, collector);
  }

 private:
  Root::ptr _root;
  MakeSeed _make_seed;
  score_t _threshold = std::numeric_limits<score_t>::lowest();
};

}  // namespace irs::top
