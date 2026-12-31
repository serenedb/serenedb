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
#include <cstring>
#include <iterator>
#include <string_view>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/writer.hpp"

namespace duckdb {

struct NestedChildText {
  idx_t (*length)(const string_t& string, bool& needs_quotes);
  idx_t (*write)(void* dest, const string_t& string, bool needs_quotes);
};

class NestedTextLength {
 public:
  explicit NestedTextLength(bool* needs_quotes) : _needs_quotes(needs_quotes) {}

  IRS_FORCE_INLINE void Raw(std::string_view text) { _length += text.size(); }

  IRS_FORCE_INLINE void Value(idx_t idx, const NestedChildText& text,
                              bool valid, const string_t& value) {
    if (valid) {
      _length += text.length(value, _needs_quotes[idx]);
    } else {
      Raw("NULL");
    }
  }

  idx_t Length() const { return _length; }

 private:
  bool* _needs_quotes;
  idx_t _length = 0;
};

class NestedTextWriter {
 public:
  NestedTextWriter(char* out, const bool* needs_quotes)
    : _out(out), _needs_quotes(needs_quotes) {}

  IRS_FORCE_INLINE void Raw(std::string_view text) {
    memcpy(_out, text.data(), text.size());
    _out += text.size();
  }

  IRS_FORCE_INLINE void Value(idx_t idx, const NestedChildText& text,
                              bool valid, const string_t& value) {
    if (valid) {
      _out += text.write(_out, value, _needs_quotes[idx]);
    } else {
      Raw("NULL");
    }
  }

  const char* End() const { return _out; }

 private:
  char* _out;
  const bool* _needs_quotes;
};

class NestedTextRows {
 public:
  NestedTextRows(Vector& result, idx_t count)
    : _rows(FlatVector::Writer<string_t>(result, count)) {}
  NestedTextRows(NestedTextRows&&) = delete;

  void WriteNull() { _rows.WriteNull(); }

  template<typename WALK>
  IRS_FORCE_INLINE void Write(idx_t max_values, WALK&& walk) {
    if (max_values > _capacity) [[unlikely]] {
      _capacity = std::bit_ceil(max_values);
      _many = irs::MakeTrackedArrayForOverwrite<bool>(_capacity);
      _needs_quotes = _many.get();
    }
    NestedTextLength length(_needs_quotes);
    walk(length);
    auto& text = _rows.WriteEmptyString(length.Length());
    NestedTextWriter writer(text.GetDataWriteable(), _needs_quotes);
    walk(writer);
    SDB_ASSERT(writer.End() == text.GetData() + length.Length());
    text.Finalize();
  }

 private:
  VectorWriter<string_t> _rows;
  bool* _needs_quotes = _few;
  idx_t _capacity = std::size(_few);
  irs::TrackedArray<bool> _many;
  bool _few[16];
};

struct StructBoundCastData;

struct NestedToVarcharCast {
 public:
  static const ByteSet QUOTE_BYTES;
  static const ByteSet OWN_TEXT_QUOTE_BYTES;

  static void WrapChildCast(BindCastInput& input, const LogicalType& child_type,
                            BoundCastInfo& child_cast);
  static void WrapChildCasts(BindCastInput& input,
                             const child_list_t<LogicalType>& children,
                             StructBoundCastData& data);
};

}  // namespace duckdb
