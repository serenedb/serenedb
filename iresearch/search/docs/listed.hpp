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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <utility>

#include "iresearch/search/docs/root.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::docs {

template<typename Docs>
class Listed : public Root {
 public:
  explicit Listed(Docs docs) : _docs{std::move(docs)} {
    SDB_ASSERT(absl::c_is_sorted(_docs));
  }

  uint32_t Run(doc_id_t min, doc_id_t max, doc_id_t* IRS_RESTRICT out) final {
    uint32_t n = 0;
    for (auto doc = SkipTo(min, max); doc < max; doc = Next()) {
      out[n++] = doc;
      ++_next;
    }
    return n;
  }

  doc_id_t SkipTo(doc_id_t min, doc_id_t) final {
    while (Next() < min) {
      ++_next;
    }
    return Next();
  }

 private:
  doc_id_t Next() const noexcept {
    return _next != _docs.size() ? _docs[_next] : doc_limits::kEOF;
  }

  Docs _docs;
  size_t _next = 0;
};

}  // namespace irs::docs
