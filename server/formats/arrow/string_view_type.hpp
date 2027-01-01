////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <bit>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

struct ArrowStringViewConstants {
 public:
  static constexpr uint8_t MAX_INLINED_BYTES = 12 * sizeof(char);
  static constexpr uint8_t PREFIX_BYTES = 4 * sizeof(char);

 public:
  ArrowStringViewConstants() = delete;
};

union arrow_string_view_t {
  //! A short text has the same bytes in a string_t. A long one is in the first
  //! buffer, at the offset.
  static arrow_string_view_t Of(const string_t& text, int32_t offset) {
    static_assert(string_t::INLINE_BYTES ==
                  ArrowStringViewConstants::MAX_INLINED_BYTES);
    auto view = std::bit_cast<arrow_string_view_t>(text);
    if (!text.IsInlined()) {
      view.ref.buffer_index = 0;
      view.ref.offset = offset;
    }
    return view;
  }

  //! Representation of inlined arrow string views
  struct {
    int32_t length;
    char data[ArrowStringViewConstants::MAX_INLINED_BYTES];
  } inlined = {};

  //! Representation of non-inlined arrow string views
  struct {
    int32_t length;
    char prefix[ArrowStringViewConstants::PREFIX_BYTES];
    int32_t buffer_index;
    int32_t offset;
  } ref;

  int32_t Length() const { return inlined.length; }
  bool IsInline() const {
    return Length() <= ArrowStringViewConstants::MAX_INLINED_BYTES;
  }

  const char* GetInlineData() const {
    return IsInline() ? inlined.data : ref.prefix;
  }
  int32_t GetBufferIndex() {
    D_ASSERT(!IsInline());
    return ref.buffer_index;
  }
  int32_t GetOffset() {
    D_ASSERT(!IsInline());
    return ref.offset;
  }
};

}  // namespace duckdb
