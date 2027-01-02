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

#include <algorithm>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/docs/root.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::docs {

class InlinePosting : public Root {
 public:
  explicit InlinePosting(const PostingMeta& meta) noexcept
    : _span{InlineSpan::Of(meta)}, _next{meta.first} {
    SDB_ASSERT(IsInline(meta));
  }

  uint32_t Run(doc_id_t min, doc_id_t max, doc_id_t* out) final {
    uint32_t n = 0;
    auto doc = _span.Seek(std::max(min, _next));
    if (_span.pair) {
      for (; doc < max; doc = _span.Seek(doc + 1)) {
        out[n++] = doc;
      }
    } else {
      for (const auto end = std::min(max, _span.last + 1); doc < end; ++doc) {
        out[n++] = doc;
      }
    }
    _next = std::max(_next, max);
    return n;
  }

  doc_id_t SkipTo(doc_id_t min, doc_id_t) final {
    return _span.Seek(std::max(min, _next));
  }

 private:
  InlineSpan _span;
  doc_id_t _next;
};

}  // namespace irs::docs
