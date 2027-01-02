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

#include <utility>

#include "iresearch/search/docs/root.hpp"
#include "iresearch/search/lead/concept.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::docs {

template<lead::Type Node>
class Walk : public Root {
 public:
  template<typename... Args>
  explicit Walk(Args&&... args) : _node{std::forward<Args>(args)...} {}

  uint32_t Run(doc_id_t min, doc_id_t max, doc_id_t* IRS_RESTRICT out) final {
    const auto found = _found;
    if (found < min) {
      return lead::GatherAll(_node, min, max, out);
    }
    if (found >= max) {
      return 0;
    }
    _found = doc_limits::kInvalid;
    *out = found;
    return 1 + lead::GatherAll(_node, found + 1, max, out + 1);
  }

  doc_id_t SkipTo(doc_id_t min, doc_id_t max) final {
    if (_found < min) {
      const auto found = lead::SeekBelow(_node, min, max);
      if (found >= max) {
        return found;
      }
      _found = found;
    }
    return _found;
  }

 private:
  Node _node;
  doc_id_t _found = doc_limits::kInvalid;
};

}  // namespace irs::docs
