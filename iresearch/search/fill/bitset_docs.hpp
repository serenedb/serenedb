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

#include <memory>
#include <utility>

#include "iresearch/search/bitset/storage.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::fill {

class BitsetDocs {
 public:
  explicit BitsetDocs(detail::BitsetStorage&& set) noexcept
    : _own{std::move(set)} {}

  explicit BitsetDocs(std::shared_ptr<const detail::BitsetStorage> set) noexcept
    : _shared{std::move(set)} {}

  doc_id_t FillOr(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    return Apply<false>(min, max, mask);
  }

  doc_id_t FillAndNot(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    return Apply<true>(min, max, mask);
  }

  detail::BitsetStorage* Folded() noexcept { return _shared ? nullptr : &_own; }

 private:
  template<bool kAndNot>
  IRS_FORCE_INLINE doc_id_t Apply(doc_id_t min, doc_id_t max,
                                  uint64_t* IRS_RESTRICT mask) {
    if (_doc >= max) {
      return _doc;
    }
    const auto& set = Set();
    detail::ApplyWindow<kAndNot>(set, min, max, mask);
    return _doc = detail::NextBit(set, max);
  }

  const detail::BitsetStorage& Set() const noexcept {
    return _shared ? *_shared : _own;
  }

  detail::BitsetStorage _own;
  std::shared_ptr<const detail::BitsetStorage> _shared;
  doc_id_t _doc = doc_limits::kInvalid;
};

}  // namespace irs::fill
