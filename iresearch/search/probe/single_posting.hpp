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

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::probe {

class InlinePostingDocs {
 public:
  explicit InlinePostingDocs(const PostingMeta& meta) noexcept
    : _span{InlineSpan::Of(meta)} {
    SDB_ASSERT(IsInline(meta));
  }

  InlinePostingDocs(const InlinePostingDocs&) = delete;
  InlinePostingDocs& operator=(const InlinePostingDocs&) = delete;
  InlinePostingDocs(InlinePostingDocs&&) = delete;
  InlinePostingDocs& operator=(InlinePostingDocs&&) = delete;

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) const noexcept {
    return _span.Seek(target);
  }

 private:
  InlineSpan _span;
};

}  // namespace irs::probe
