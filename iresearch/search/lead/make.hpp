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

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/detail/scored_context.hpp"
#include "iresearch/search/lead/node.hpp"
#include "iresearch/search/queries/term_state.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/query_memory.hpp"

namespace irs::lead {

Node::ptr MakePostingDocs(PlanMemory& memory,
                          const detail::PostingClause& posting,
                          const SegmentView& segment);
Node::ptr MakePostingScored(PlanMemory& memory,
                            const detail::PostingClause& posting,
                            const SegmentView& segment,
                            const detail::ScoreRecipe& recipe);

Node::ptr MakeAllDocs(PlanMemory& memory, const SegmentView& segment);
Node::ptr MakeAllScored(PlanMemory& memory, const SegmentView& segment,
                        score_t score);

}  // namespace irs::lead
