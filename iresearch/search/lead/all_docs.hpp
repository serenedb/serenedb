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
#include <cstdint>
#include <numeric>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::lead {

class AllDocs {
 public:
  explicit AllDocs(const SegmentView& segment) noexcept
    : _last{static_cast<doc_id_t>(segment.Docs()) - 1} {}

  doc_id_t Next() noexcept {
    if (_doc >= _last) {
      return _doc = doc_limits::kEOF;
    }
    return ++_doc;
  }

  doc_id_t Seek(doc_id_t target) noexcept {
    if (target <= _doc) {
      return _doc;
    }
    return _doc = target > _last ? doc_limits::kEOF : target;
  }

  uint32_t Pass(doc_id_t& doc, doc_id_t max, uint32_t cap) noexcept {
    SDB_ASSERT(doc == _doc && doc < max);
    const auto stop = std::min(max, _last + 1);
    const auto n = static_cast<uint32_t>(std::min<uint64_t>(cap, stop - doc));
    _doc = doc + n - 1;
    doc = Next();
    return n;
  }

  uint32_t Gather(doc_id_t& doc, doc_id_t max, doc_id_t* out,
                  uint32_t cap) noexcept {
    const auto first = doc;
    const auto n = Pass(doc, max, cap);
    std::iota(out, out + n, first);
    return n;
  }

  uint64_t Count(doc_id_t min, doc_id_t max) noexcept {
    const auto from = Seek(min);
    if (from >= max) {
      return 0;
    }
    const auto stop = std::min(max, _last + 1);
    Seek(stop);
    return static_cast<uint32_t>(stop - from);
  }

 private:
  doc_id_t _last;
  doc_id_t _doc = doc_limits::kInvalid;
};

}  // namespace irs::lead
