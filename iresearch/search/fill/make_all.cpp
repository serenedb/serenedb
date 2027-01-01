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

#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/with_mask.hpp"
#include "iresearch/search/fill/all_docs.hpp"
#include "iresearch/search/fill/constant_scored.hpp"
#include "iresearch/search/fill/family.hpp"
#include "iresearch/search/fill/impl.hpp"
#include "iresearch/search/fill/make.hpp"

namespace irs::fill {

Node::ptr MakeAllDocs(const SegmentView& segment) {
  return std::make_unique<Impl<AllDocs>>(segment);
}

Node::ptr Family::MakeLiveDocs(const SegmentView& segment) {
  return ResolveDocsMask(
    segment, [&]<DocsMaskType Mask>(Mask docs_mask) -> Node::ptr {
      return std::make_unique<Impl<LiveDocs<Mask>>>(
        std::move(docs_mask), static_cast<doc_id_t>(segment.Docs()));
    });
}

Node::ptr MakeAllScored(const SegmentView& segment, ScoreMergeType merge,
                        score_t score) {
  return std::make_unique<Impl<ConstantScored<AllDocs>>>(merge, score, segment);
}

}  // namespace irs::fill
