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

#include <memory>
#include <utility>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/leaf/plain_scored.hpp"
#include "iresearch/search/leaf/posting_probe.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/probe/constant_scored.hpp"
#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/probe/make.hpp"
#include "iresearch/search/probe/plan.hpp"
#include "iresearch/search/probe/posting_scored.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"

namespace irs::probe {

Node::ptr MakePostingDocs(const detail::PostingClause& posting,
                          const SegmentView&) {
  return ResolvePostingDocs<Node::ptr>(
    posting, [&]<typename Leaf>(auto&&... args) -> Node::ptr {
      return std::make_unique<Impl<Leaf>>(
        std::forward<decltype(args)>(args)...);
    });
}

Node::ptr MakePostingScored(const detail::PostingClause& posting,
                            const SegmentView& segment,
                            const detail::ScoreRecipe& recipe) {
  const auto& meta = posting.state.cookie;
  SDB_ASSERT(meta.docs_count != 0);
  const auto args = recipe.Args(posting.stats, posting.boost);
  const bool scores = args.stats != nullptr;
  if (scores || meta.docs_count == 1) {
    if (const auto constant = detail::ConstantOf(segment, posting, args)) {
      return ResolvePostingDocs<Node::ptr>(
        posting, [&]<typename Leaf>(auto&&... rest) -> Node::ptr {
          return std::make_unique<Impl<ConstantScored<Leaf>>>(
            *constant, std::forward<decltype(rest)>(rest)...);
        });
    }
  }
  SDB_ASSERT(posting.state.reader != nullptr);
  const auto& own = *posting.state.reader;
  return Resolve(detail::DocOf(own), [&]<typename Input> -> Node::ptr {
    if (!scores) {
      using Leaf = detail::PlainProbeScored<Input>;
      return std::make_unique<Impl<Leaf>>(
        meta, detail::DocOf(own), detail::LayoutOf(own), detail::BoundsOf(own));
    }
    using Leaf = detail::PostingProbeScored<Input>;
    return std::make_unique<Impl<Leaf>>(meta, detail::DocOf(own), segment, own,
                                        args);
  });
}

}  // namespace irs::probe
