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

#include <absl/container/inlined_vector.h>

#include <bit>
#include <cstring>
#include <string_view>
#include <utility>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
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

  IRS_FORCE_INLINE void Next() {
    if (std::exchange(_separated, true)) {
      Raw(", ");
    }
  }

  template<typename ENTRY>
  IRS_FORCE_INLINE void Value(const NestedChildText& text, const ENTRY& value) {
    if (value.IsValid()) {
      _length += text.length(value.GetValue(), *_needs_quotes++);
    } else {
      Raw("NULL");
    }
  }

  idx_t Length() const { return _length; }

 private:
  bool* _needs_quotes;
  idx_t _length = 0;
  bool _separated = false;
};

class NestedTextWriter {
 public:
  NestedTextWriter(char* out, const bool* needs_quotes)
    : _out(out), _needs_quotes(needs_quotes) {}

  IRS_FORCE_INLINE void Raw(std::string_view text) {
    memcpy(_out, text.data(), text.size());
    _out += text.size();
  }

  IRS_FORCE_INLINE void Next() {
    if (std::exchange(_separated, true)) {
      Raw(", ");
    }
  }

  template<typename ENTRY>
  IRS_FORCE_INLINE void Value(const NestedChildText& text, const ENTRY& value) {
    if (value.IsValid()) {
      _out += text.write(_out, value.GetValue(), *_needs_quotes++);
    } else {
      Raw("NULL");
    }
  }

  const char* End() const { return _out; }

 private:
  char* _out;
  const bool* _needs_quotes;
  bool _separated = false;
};

class NestedTextRows {
 public:
  NestedTextRows(Vector& result, idx_t count)
    : _rows(FlatVector::Writer<string_t>(result, count)) {}

  void WriteNull() { _rows.WriteNull(); }

  template<typename WALK>
  IRS_FORCE_INLINE void Write(idx_t max_values, WALK&& walk) {
    if (max_values > _needs_quotes.size()) [[unlikely]] {
      _needs_quotes.resize(std::bit_ceil(max_values));
    }
    bool* const needs_quotes = _needs_quotes.data();
    NestedTextLength length(needs_quotes);
    walk(length);
    auto& text = _rows.WriteEmptyString(length.Length());
    NestedTextWriter writer(text.GetDataWriteable(), needs_quotes);
    walk(writer);
    SDB_ASSERT(writer.End() == text.GetData() + length.Length());
    text.Finalize();
  }

 private:
  VectorWriter<string_t> _rows;
  absl::InlinedVector<bool, 16, irs::DefaultInitAllocator<bool>> _needs_quotes;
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
