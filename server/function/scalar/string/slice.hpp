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
#include <cstddef>
#include <cstdint>

#include "iresearch/types/bit.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_count.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {

struct Slice {
  size_t offset = 0;
  size_t size = 0;
};

inline Slice SliceOf(size_t size, int64_t start) {
  const auto offset = static_cast<size_t>(std::max<int64_t>(start, 1) - 1);
  return offset < size ? Slice{offset, size - offset} : Slice{};
}

inline Slice SliceOf(size_t size, int64_t start, int64_t length) {
  if (length < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SUBSTRING_ERROR),
                    ERR_MSG("negative substring length not allowed"));
  }
  int64_t end = 0;
  if (__builtin_add_overflow(start, length, &end)) {
    return SliceOf(size, start);
  }
  if (end < 1) {
    return {};
  }
  const auto from = std::max<int64_t>(start, 1);
  const auto offset = static_cast<size_t>(from - 1);
  return offset < size
           ? Slice{offset,
                   std::min(size - offset, static_cast<size_t>(end - from))}
           : Slice{};
}

struct SliceBytes {
  static size_t Size(const string_t& data) { return data.GetSize(); }

  static size_t Offset(const string_t& data, int64_t position) {
    return std::min<size_t>(std::max<int64_t>(position, 1) - 1, Size(data));
  }

  static string_t Take(Vector&, const string_t& data, Slice slice) {
    return string_t{data.AsView().substr(slice.offset, slice.size)};
  }

  static void Replace(auto& writer, const string_t& data, size_t from,
                      size_t to, const string_t& replacement) {
    const auto bytes = data.AsView();
    auto& out =
      writer.WriteEmptyString(from + replacement.GetSize() + bytes.size() - to);
    auto* ptr = out.GetDataWriteable();
    ptr = absl::c_copy(bytes.substr(0, from), ptr);
    ptr = absl::c_copy(replacement.AsView(), ptr);
    absl::c_copy(bytes.substr(to), ptr);
    out.Finalize();
  }
};

struct SliceCharacters : SliceBytes {
  static size_t Size(const string_t& data) {
    return Utf8CharacterCount(data.GetData(), data.GetSize());
  }

  static size_t Offset(const string_t& data, int64_t position) {
    return Utf8CharacterOffset(data.GetData(), data.GetSize(),
                               std::max<int64_t>(position, 1) - 1);
  }
};

struct SliceBits {
  static size_t Size(const string_t& data) { return Bit::BitLength(data); }

  static size_t Offset(const string_t& data, int64_t position) {
    return std::min<size_t>(std::max<int64_t>(position, 1) - 1, Size(data));
  }

  static string_t Take(Vector& result, const string_t& data, Slice slice) {
    auto out =
      StringVector::EmptyString(result, Bit::ComputeBitstringLen(slice.size));
    Bit::SetEmptyBitString(out, slice.size);
    Bit::CopyBits(data, slice.offset, slice.size, out, 0);
    return out;
  }

  static void Replace(auto& writer, const string_t& data, size_t from,
                      size_t to, const string_t& replacement) {
    const auto middle = Size(replacement);
    const auto tail = Size(data) - to;
    const auto size = from + middle + tail;
    auto& out = writer.WriteEmptyString(Bit::ComputeBitstringLen(size));
    Bit::SetEmptyBitString(out, size);
    Bit::CopyBits(data, 0, from, out, 0);
    Bit::CopyBits(replacement, 0, middle, out, from);
    Bit::CopyBits(data, to, tail, out, from + middle);
  }
};

}  // namespace duckdb
