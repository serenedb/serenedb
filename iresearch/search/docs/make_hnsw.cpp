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
#include <vector>

#include "iresearch/search/docs/family.hpp"
#include "iresearch/search/docs/listed.hpp"
#include "iresearch/search/docs/make.hpp"
#include "iresearch/search/queries/hnsw.hpp"

namespace irs::docs {

Root::ptr Family::Make(const HnswQuery& query, const Context&) {
  const auto hits = query.RunSearch();
  std::vector<doc_id_t> docs;
  docs.reserve(hits.size());
  for (const auto& hit : hits) {
    docs.push_back(hit.doc);
  }
  return std::make_unique<Listed<std::vector<doc_id_t>>>(std::move(docs));
}

}  // namespace irs::docs
