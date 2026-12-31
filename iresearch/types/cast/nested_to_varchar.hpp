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

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include <bit>
#include <cstring>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/writer.hpp"

namespace duckdb {

struct NestedChildText {
  const ByteSet* quote_bytes = nullptr;
};

struct StructBoundCastData;

struct NestedToVarcharCast {
 public:
  static const ByteSet QUOTE_BYTES;
  static const ByteSet OWN_TEXT_QUOTE_BYTES;

  IRS_FORCE_INLINE static bool NeedsQuotes(std::string_view text,
                                           const ByteSet& quote_bytes) {
    return text.empty() || absl::ascii_isspace(text.front()) ||
           absl::ascii_isspace(text.back()) ||
           absl::EqualsIgnoreCase(text, "null") || quote_bytes.In(text);
  }

  static idx_t QuotedLength(std::string_view text) {
    return text.size() + CountSpecials(text, MatchAny('\'', '\\')) + 2;
  }

  static idx_t WriteQuotedText(char* out, std::string_view text) {
    *out = '\'';
    char* end = WritePrefixed(out + 1, text, MatchAny('\'', '\\'), '\\');
    *end++ = '\'';
    return NumericCast<idx_t>(end - out);
  }

  static std::string QuotedText(std::string_view text) {
    std::string quoted;
    quoted.resize_and_overwrite(QuotedLength(text), [&](char* out, size_t) {
      return WriteQuotedText(out, text);
    });
    return quoted;
  }

  IRS_FORCE_INLINE static idx_t StringLength(std::string_view text,
                                             const ByteSet* quote_bytes,
                                             bool& needs_quotes) {
    needs_quotes = quote_bytes && NeedsQuotes(text, *quote_bytes);
    return needs_quotes ? QuotedLength(text) : text.size();
  }

  IRS_FORCE_INLINE static char* WriteString(char* out, std::string_view text,
                                            bool needs_quotes) {
    if (needs_quotes) {
      return out + WriteQuotedText(out, text);
    }
    memcpy(out, text.data(), text.size());
    return out + text.size();
  }

  static NestedChildText BindChildText(BindCastInput& input,
                                       const LogicalType& type);
  static void WrapChildCast(BindCastInput& input, const LogicalType& child_type,
                            BoundCastInfo& child_cast);
  static void WrapChildCasts(BindCastInput& input,
                             const child_list_t<LogicalType>& children,
                             StructBoundCastData& data);
};

class NestedTextLength {
 public:
  explicit NestedTextLength(bool* needs_quotes) : _needs_quotes(needs_quotes) {}

  IRS_FORCE_INLINE void Raw(std::string_view text) { _length += text.size(); }

  IRS_FORCE_INLINE void Value(idx_t idx, const NestedChildText& child,
                              bool valid, const string_t& value) {
    if (valid) {
      _length += NestedToVarcharCast::StringLength(
        value.AsView(), child.quote_bytes, _needs_quotes[idx]);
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

  IRS_FORCE_INLINE void Value(idx_t idx, const NestedChildText&, bool valid,
                              const string_t& value) {
    if (valid) {
      _out = NestedToVarcharCast::WriteString(_out, value.AsView(),
                                              _needs_quotes[idx]);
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
      _many = std::make_unique_for_overwrite<bool[]>(_capacity);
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
  std::unique_ptr<bool[]> _many;
  bool _few[16];
};

}  // namespace duckdb
