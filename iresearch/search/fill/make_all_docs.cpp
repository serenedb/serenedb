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

#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/with_mask.hpp"
#include "iresearch/search/fill/all_docs.hpp"
#include "iresearch/search/fill/family.hpp"
#include "iresearch/search/fill/impl.hpp"
#include "iresearch/search/fill/make.hpp"

namespace irs::fill {

Node::ptr MakeAllDocs(PlanMemory& memory, const SegmentView& segment) {
  return MakeArenaUnique<Impl<AllDocs>>(memory, segment);
}

Node::ptr Family::MakeLiveDocs(PlanMemory& memory, const SegmentView& segment) {
  return ResolveDocsMask(segment,
                         [&]<DocsMaskType Mask>(Mask docs_mask) -> Node::ptr {
                           return MakeArenaUnique<Impl<LiveDocs<Mask>>>(
                             memory, std::move(docs_mask), LiveEnd(segment));
                         });
}

}  // namespace irs::fill
