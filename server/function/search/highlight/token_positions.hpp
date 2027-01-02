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
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace sdb::connector::highlight {

class TokenPositions final : public irs::PosAttr {
 public:
  void Clear() noexcept { _tokens.clear(); }

  void Add(uint32_t pos, uint32_t start, uint32_t end) {
    if (_tokens.empty() || _tokens.back().pos != pos) {
      _tokens.emplace_back(pos, start, end);
    }
  }

  uint32_t DocFreq() const noexcept {
    return static_cast<uint32_t>(_tokens.size());
  }

  const irs::OffsAttr& Offsets() const noexcept { return _offsets; }

  irs::Attribute* GetMutable(irs::TypeInfo::type_id id) noexcept final {
    return id == irs::Type<irs::OffsAttr>::id() ? &_offsets : nullptr;
  }

  void reset() final {
    _next = 0;
    _value = irs::pos_limits::invalid();
  }

  bool next() final {
    if (_next == _tokens.size()) {
      _value = irs::pos_limits::eof();
      return false;
    }
    const auto& token = _tokens[_next++];
    _value = token.pos;
    _offsets.start = token.start;
    _offsets.end = token.end;
    return true;
  }

  value_t seek(value_t target) final {
    while (_value < target && next()) {
    }
    return _value;
  }

 private:
  struct Token {
    uint32_t pos;
    uint32_t start;
    uint32_t end;
  };

  irs::TrackedVector<Token> _tokens;
  irs::OffsAttr _offsets;
  size_t _next = 0;
};

}  // namespace sdb::connector::highlight
