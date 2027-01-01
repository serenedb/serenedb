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

#include "iresearch/search/count/family.hpp"
#include "iresearch/search/count/make.hpp"
#include "iresearch/search/queries/hnsw.hpp"

namespace irs::count {

Root::ptr Family::Make(const HnswQuery& query, const Context& ctx) {
  auto hits = query.RunSearch(ctx.table);
  if (!ctx.table || query.Folds(*ctx.table)) {
    return MakeConstant(hits.size());
  }
  uint64_t live = 0;
  doc_id_t docs[kScoreBlock];
  for (size_t i = 0; i < hits.size();) {
    uint32_t n = 0;
    for (; n < kScoreBlock && i < hits.size(); ++i) {
      docs[n++] = hits[i].doc;
    }
    live += ctx.table->Narrow(docs, nullptr, n);
  }
  return MakeConstant(live);
}

}  // namespace irs::count
