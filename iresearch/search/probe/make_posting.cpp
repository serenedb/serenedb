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

#include <utility>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/plain_scored.hpp"
#include "iresearch/search/detail/posting_probe.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/probe/constant_scored.hpp"
#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/probe/make.hpp"
#include "iresearch/search/probe/plan.hpp"
#include "iresearch/search/probe/posting_scored.hpp"
#include "iresearch/search/probe/single_posting.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"

namespace irs::probe {

Node::ptr MakePostingDocs(PlanMemory& memory,
                          const detail::PostingClause& posting,
                          const SegmentView&) {
  return ResolvePostingDocs<Node::ptr>(
    posting, [&]<typename Leaf>(auto&&... args) -> Node::ptr {
      return MakeArenaUnique<Impl<Leaf>>(memory,
                                         std::forward<decltype(args)>(args)...);
    });
}

namespace {

Node::ptr MakeSinglePostingScored(PlanMemory& memory,
                                  const detail::PostingClause& posting,
                                  const SegmentView& segment,
                                  const detail::ScoreRecipe& recipe) {
  const auto& meta = posting.state.cookie;
  SDB_ASSERT(meta.docs_count == 1);
  SDB_ASSERT(posting.state.reader != nullptr);
  const auto doc = doc_limits::min() + meta.doc_delta;
  const auto value =
    posting.stats.stats != nullptr
      ? detail::SingleDocScore(segment, *posting.state.reader, doc, meta.freq,
                               recipe.Args(posting.stats, posting.boost))
      : score_t{0};
  using Node = ConstantScored<SinglePostingDocs>;
  return MakeArenaUnique<Impl<Node>>(memory, memory, value, meta);
}

}  // namespace

Node::ptr MakePostingScored(PlanMemory& memory,
                            const detail::PostingClause& posting,
                            const SegmentView& segment,
                            const detail::ScoreRecipe& recipe) {
  const auto& meta = posting.state.cookie;
  SDB_ASSERT(meta.docs_count != 0);
  if (meta.docs_count == 1) {
    return MakeSinglePostingScored(memory, posting, segment, recipe);
  }
  SDB_ASSERT(posting.state.reader != nullptr);
  const auto& own = *posting.state.reader;
  const auto scores = posting.stats.stats != nullptr;
  if (scores) {
    if (const auto value = detail::ConstantOf(
          segment, own, recipe.Args(posting.stats, posting.boost))) {
      return ResolvePostingDocs<Node::ptr>(
        posting, [&]<typename Leaf>(auto&&... args) -> Node::ptr {
          return MakeArenaUnique<Impl<ConstantScored<Leaf>>>(
            memory, memory, *value, std::forward<decltype(args)>(args)...);
        });
    }
  }
  return Resolve(detail::DocOf(own), [&]<typename Input> -> Node::ptr {
    if (!scores) {
      using Leaf = detail::PlainProbeScored<Input>;
      return MakeArenaUnique<Impl<Leaf>>(memory, meta, detail::DocOf(own),
                                         detail::LayoutOf(own),
                                         detail::BoundsOf(own));
    }
    using Leaf = detail::PostingProbeScored<Input>;
    return MakeArenaUnique<Impl<Leaf>>(
      memory, meta, detail::DocOf(own), segment, own,
      recipe.Args(posting.stats, posting.boost));
  });
}

}  // namespace irs::probe
