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
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::lead {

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

  doc_id_t Next() noexcept {
    if (_doc < _span.first) {
      return _doc = _span.first;
    }
    if (_doc < _span.last) {
      return _doc = _span.pair ? _span.last : _doc + 1;
    }
    return _doc = doc_limits::kEOF;
  }

  doc_id_t Seek(doc_id_t target) noexcept {
    if (target <= _doc) {
      return _doc;
    }
    return _doc = _span.Seek(target);
  }

 private:
  InlineSpan _span;
  doc_id_t _doc = doc_limits::kInvalid;
};

}  // namespace irs::lead
