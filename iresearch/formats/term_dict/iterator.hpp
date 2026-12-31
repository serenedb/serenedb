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

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/meta/attribute_provider.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs::term_dict {

template<typename Derived, bool kHasPayload>
class TermIteratorBase : public SeekTermIterator {
 public:
  Attribute* GetMutable(TypeInfo::type_id type) noexcept final {
    if constexpr (kHasPayload) {
      if (type == irs::Type<PayAttr>::id()) {
        return &_pay;
      }
    }
    return type == irs::Type<TermAttr>::id() ? &_term : nullptr;
  }

  bytes_view value() const noexcept final { return _term.value; }

  bool seek(bytes_view target) final {
    return static_cast<Derived&>(*this).seek_ge(target) == SeekResult::Found;
  }

 protected:
  enum class Position : uint8_t {
    Before,
    At,
    After,
  };

  TermIteratorBase() noexcept {
    if constexpr (kHasPayload) {
      _pay.value = {&_payload, sizeof(_payload)};
    }
  }

  bool StandAt(bytes_view term) noexcept {
    _position = Position::At;
    _term.value = term;
    return true;
  }

  bool End() noexcept {
    _position = Position::After;
    _term.value = {};
    return false;
  }

  TermAttr _term;
  [[no_unique_address]] utils::Need<kHasPayload, PayAttr> _pay;
  byte_type _payload = 0;
  Position _position = Position::Before;
};

}  // namespace irs::term_dict
