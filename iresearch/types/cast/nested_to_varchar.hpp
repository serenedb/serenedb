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

#include <algorithm>
#include <bit>
#include <cstring>
#include <iterator>
#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/writer.hpp"

namespace duckdb {

struct NestedChildText {
  const ByteSet* quote_bytes = nullptr;
  bool is_string = false;
  CastTextForm form = CastTextForm::OTHER;
  int8_t extra_float_digits = 1;

  bool NeedsCast() const { return !is_string && form == CastTextForm::OTHER; }
};

struct NestedField {
  const Vector* values;
  NestedChildText text;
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
  static NestedChildText BindChildText(BindCastInput& input,
                                       const LogicalType& type,
                                       const BoundCastInfo& cast);
  static void WrapChildCast(BindCastInput& input, const LogicalType& child_type,
                            BoundCastInfo& child_cast);
  static void WrapChildCasts(BindCastInput& input,
                             const child_list_t<LogicalType>& children,
                             StructBoundCastData& data);

  template<typename WRITE>
  static bool WriteRows(const Vector& source, Vector& result, idx_t count,
                        WRITE&& write) {
    const bool constant = source.GetVectorType() == VectorType::CONSTANT_VECTOR;
    write(constant ? std::min<idx_t>(count, 1) : count);
    if (constant) {
      result.SetVectorType(VectorType::CONSTANT_VECTOR);
    }
    return true;
  }

  static void WriteLists(const Vector& vector, const NestedChildText& child,
                         Vector& result, idx_t count);
  static void WriteMaps(const Vector& vector, const NestedChildText& key,
                        const NestedChildText& value, Vector& result,
                        idx_t count);
  static void WriteStructs(const Vector& vector,
                           std::span<const NestedField> fields,
                           std::span<const std::string> frame, Vector& result,
                           idx_t count);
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

  template<typename WRITE>
  IRS_FORCE_INLINE void WriteUpTo(idx_t max_length, WRITE&& write) {
    auto& arena = _rows.GetHeap().GetAllocator();
    const bool in_place = max_length <= MAX_RESERVED;
    char* const begin = in_place ? char_ptr_cast(arena.Allocate(max_length))
                                 : irs::RoomFor(_long, max_length);
    const std::string_view text(begin, write(begin));
    SDB_ASSERT(text.size() <= max_length);
    _rows.WriteStringRef(
      in_place ? StringVector::FinalizeShrinkableBuffer(
                   arena, data_ptr_cast(begin), max_length, text.size())
               : arena.MakeString(text));
  }

 private:
  static constexpr idx_t MAX_RESERVED = idx_t(1) << 20;

  VectorWriter<string_t> _rows;
  bool* _needs_quotes = _few;
  idx_t _capacity = std::size(_few);
  std::unique_ptr<bool[]> _many;
  irs::ScratchVector<char> _long;
  bool _few[16];
};

}  // namespace duckdb
