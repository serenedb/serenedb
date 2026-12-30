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
#include <cstring>

#include "iresearch/formats/column/list_ingest.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs {

bool ListKeys::Node::RangeValid(uint64_t e, uint64_t length) const {
  if (all_valid) {
    return true;
  }
  for (uint64_t k = e; k < e + length; ++k) {
    if (!format.validity.RowIsValid(Index(k))) {
      return false;
    }
  }
  return true;
}

bool ListKeys::Node::Equal(uint64_t e, const Node& other, uint64_t f) const {
  const bool valid = Valid(e);
  if (valid != other.Valid(f)) {
    return false;
  }
  if (!valid) {
    return true;
  }
  switch (kind) {
    case Kind::Fixed:
      return std::memcmp(At(e), other.At(f), width) == 0;
    case Kind::String:
      return Text(e) == other.Text(f);
    case Kind::Struct:
      for (size_t c = 0; c < children.size(); ++c) {
        if (!children[c].Equal(e, other.children[c], f)) {
          return false;
        }
      }
      return true;
    case Kind::List: {
      const auto& a = Entry(e);
      const auto& b = other.Entry(f);
      return a.length == b.length &&
             children[0].EqualRange(a.offset, other.children[0], b.offset,
                                    a.length);
    }
    case Kind::Array:
      return children[0].EqualRange(Index(e) * width, other.children[0],
                                    other.Index(f) * width, width);
  }
  SDB_UNREACHABLE();
}

bool ListKeys::Node::EqualRange(uint64_t e, const Node& other, uint64_t f,
                                uint64_t length) const {
  if (kind == Kind::Struct && RangeValid(e, length) &&
      other.RangeValid(f, length)) {
    for (size_t c = 0; c < children.size(); ++c) {
      if (!children[c].EqualRange(e, other.children[c], f, length)) {
        return false;
      }
    }
    return true;
  }
  if ((kind == Kind::Fixed || kind == Kind::String) && flat && other.flat &&
      RangeValid(e, length) && other.RangeValid(f, length)) {
    if (kind == Kind::Fixed) {
      return std::memcmp(format.data + e * width, other.format.data + f * width,
                         length * width) == 0;
    }
    const auto* x = reinterpret_cast<const duckdb::string_t*>(format.data) + e;
    return std::equal(
      x, x + length,
      reinterpret_cast<const duckdb::string_t*>(other.format.data) + f);
  }
  for (uint64_t k = 0; k < length; ++k) {
    if (!Equal(e + k, other, f + k)) {
      return false;
    }
  }
  return true;
}

IRS_FORCE_INLINE bool ListKeys::Equal(size_t chunk, uint64_t offset,
                                      uint64_t source_offset,
                                      uint64_t length) const {
  return _chunks[chunk].EqualRange(offset, _chunks[kSource], source_offset,
                                   length);
}

IRS_FORCE_INLINE uint64_t ListIngest::NullCode() {
  if (_sequence) {
    _last_code = _next_code++;
    _ends.push_back(_running);
  }
  return _last_code;
}

IRS_FORCE_INLINE bool ListIngest::Matches(
  uint32_t rep, const duckdb::list_entry_t& entry) const {
  const auto& r = _reps[rep];
  return r.length == entry.length &&
         (entry.length == 0 ||
          _keys.Equal(r.chunk, r.offset, entry.offset, entry.length));
}

}  // namespace irs
