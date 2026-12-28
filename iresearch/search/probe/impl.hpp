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

#include <span>
#include <utility>
#include <vector>

#include "iresearch/search/plan/erasure.hpp"
#include "iresearch/search/probe/concept.hpp"
#include "iresearch/search/probe/node.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::probe {

template<Type L>
class Impl : public Node {
 public:
  template<typename... Args>
  explicit Impl(Args&&... args) : _leaf{std::forward<Args>(args)...} {}

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) final {
    return _leaf.Probe(target);
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot) final {
    if constexpr (ScoredType<L>) {
      _leaf.FetchScoreArgs(slot);
    }
  }

  IRS_FORCE_INLINE ScoreFunction PrepareScore() final {
    if constexpr (ScoredType<L>) {
      return _leaf.PrepareScore();
    } else {
      return ScoreFunction::Default();
    }
  }

  const detail::ScoreInputs* Inputs() const final {
    if constexpr (requires(const L& leaf) { leaf.Inputs(); }) {
      return _leaf.Inputs();
    } else {
      return nullptr;
    }
  }

 private:
  L _leaf;
};

class Erased {
 public:
  Erased() = default;

  explicit Erased(Node::ptr node) noexcept : _node{std::move(node)} {}

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    return _node->Probe(target);
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot) {
    _node->FetchScoreArgs(slot);
  }

  IRS_FORCE_INLINE ScoreFunction PrepareScore() {
    return _node->PrepareScore();
  }

  IRS_FORCE_INLINE void CollectScorers(std::vector<ScoreFunction>& out) {
    detail::AppendScorer(out, PrepareScore());
  }

  IRS_FORCE_INLINE bool Valid() const noexcept { return _node != nullptr; }

 private:
  Node::ptr _node;
};

struct TakeLeaves {
  void operator()(Erased& leaf, size_t i) const noexcept {
    leaf = std::move(leaves[i]);
  }

  std::span<Erased> leaves;
};

}  // namespace irs::probe
