////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>

#include <vector>

#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/utils/byte_set.hpp"
#include "iresearch/utils/utf8_character_utils.hpp"

namespace duckdb {
namespace {

struct SpaceSeparators {
  bool HasAscii(uint8_t character) const { return character == ' '; }

  bool Has(int32_t codepoint) const {
    return irs::utf8_utils::CharGeneralCategory(static_cast<uint32_t>(
             codepoint)) == irs::utf8_utils::GeneralCategory('Z', 's');
  }
};

class CharacterSet {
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

  bool Has(int32_t codepoint) const {
    return absl::c_linear_search(_others, codepoint);
  }

 private:
  string_t _characters{uint32_t{0}};
  irs::ByteSet _ascii;
  std::vector<int32_t> _others;
};

template<bool LTRIM, bool RTRIM, typename Trimmed>
string_t TrimText(const string_t& text, const Trimmed& trimmed) {
  const char* const data = text.GetData();
  const idx_t size = text.GetSize();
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
  CharacterSet set;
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
