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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>

#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/icu/utf8_character_utils.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {
namespace {

struct SpaceSeparators {
  bool HasAscii(uint8_t character) const { return character == ' '; }

  uint32_t AsciiInlined(const string_t& text) const {
    return irs::simd::MoveMask(std::bit_cast<irs::simd::U8x16>(text) ==
                               uint8_t{' '});
  }

  bool Has(int32_t codepoint) const {
    return irs::utf8_utils::CharGeneralCategory(static_cast<uint32_t>(
             codepoint)) == irs::utf8_utils::GeneralCategory('Z', 's');
  }
};

class TrimmedCharacters {
 public:
  void Load(const string_t& characters) {
    if (characters == _characters) {
      return;
    }
    _characters = characters;
    _ascii = {};
    _others.clear();
    const char* const data = characters.GetData();
    const idx_t size = characters.GetSize();
    for (idx_t at = 0; at < size;) {
      int32_t codepoint;
      at += DecodeCodepoint(data + at, size - at, codepoint);
      if (codepoint < 0x80) {
        _ascii.Add(static_cast<uint8_t>(codepoint));
      } else {
        _others.push_back(codepoint);
      }
    }
  }

  bool HasAscii(uint8_t character) const { return _ascii.Contains(character); }

  uint32_t AsciiInlined(const string_t& text) const {
    return irs::ClassifyByteSet16(
      reinterpret_cast<const irs::byte_type*>(&text), _ascii);
  }

  bool Has(int32_t codepoint) const {
    return absl::c_linear_search(_others, codepoint);
  }

 private:
  string_t _characters{uint32_t{0}};
  irs::ByteSet _ascii;
  irs::TrackedVector<int32_t> _others;
};

template<bool LTRIM, bool RTRIM, typename Trimmed>
string_t TrimText(const string_t& text, const Trimmed& trimmed) {
  const char* const data = text.GetData();
  const idx_t size = text.GetSize();
  const auto may_be_trimmed = [&](char character) {
    const auto byte = static_cast<uint8_t>(character);
    return byte >= 0x80 || trimmed.HasAscii(byte);
  };
  if (size == 0 || !((LTRIM && may_be_trimmed(data[0])) ||
                     (RTRIM && may_be_trimmed(data[size - 1])))) {
    return text;
  }
  const auto trimmed_bytes = [&](idx_t begin, idx_t end) -> idx_t {
    if (const auto byte = static_cast<uint8_t>(data[begin]); byte < 0x80) {
      return trimmed.HasAscii(byte);
    }
    int32_t codepoint;
    const auto bytes = DecodeCodepoint(data + begin, end - begin, codepoint);
    return trimmed.Has(codepoint) ? bytes : 0;
  };
  idx_t begin = 0;
  idx_t end = size;
  if (text.IsInlined()) {
    constexpr auto LENGTH_BYTES = sizeof(string_t) - string_t::INLINE_LENGTH;
    const auto ends_at = uint32_t{1} << size;
    const auto kept =
      ~(trimmed.AsciiInlined(text) >> LENGTH_BYTES) & (ends_at - 1);
    begin = LTRIM ? std::countr_zero(kept | ends_at) : 0;
    end = RTRIM ? std::max<idx_t>(begin, std::bit_width(kept)) : size;
  }
  while (LTRIM && begin < end) {
    const auto bytes = trimmed_bytes(begin, end);
    if (bytes == 0) {
      break;
    }
    begin += bytes;
  }
  while (RTRIM && begin < end) {
    idx_t last = end - 1;
    while (last > begin && irs::utf8_utils::IsContinuation(data[last])) {
      --last;
    }
    if (trimmed_bytes(last, end) == 0) {
      break;
    }
    end = last;
  }
  return end - begin == size
           ? text
           : string_t(data + begin, UnsafeNumericCast<uint32_t>(end - begin));
}

template<bool LTRIM, bool RTRIM>
void TrimSpacesFunction(DataChunk& args, ExpressionState&, Vector& result) {
  StringVector::AddHeapReference(result, args.data[0]);
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, [](const string_t& text) {
      return TrimText<LTRIM, RTRIM>(text, SpaceSeparators{});
    });
}

template<bool LTRIM, bool RTRIM>
void TrimCharactersFunction(DataChunk& args, ExpressionState&, Vector& result) {
  TrimmedCharacters set;
  StringVector::AddHeapReference(result, args.data[0]);
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result,
    [&](const string_t& text, const string_t& characters) {
      set.Load(characters);
      return TrimText<LTRIM, RTRIM>(text, set);
    });
}

template<bool LTRIM, bool RTRIM>
ScalarFunctionSet TrimFunctions() {
  ScalarFunctionSet set;
  ScalarFunction spaces({}, LogicalType::VARCHAR,
                        TrimSpacesFunction<LTRIM, RTRIM>);
  spaces.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  set.AddFunction(std::move(spaces));
  ScalarFunction characters({}, LogicalType::VARCHAR,
                            TrimCharactersFunction<LTRIM, RTRIM>);
  characters.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("characters", LogicalType::VARCHAR);
  set.AddFunction(std::move(characters));
  return set;
}

}  // namespace

ScalarFunctionSet TrimFun::GetFunctions() {
  return TrimFunctions<true, true>();
}

ScalarFunctionSet LtrimFun::GetFunctions() {
  return TrimFunctions<true, false>();
}

ScalarFunctionSet RtrimFun::GetFunctions() {
  return TrimFunctions<false, true>();
}

}  // namespace duckdb
