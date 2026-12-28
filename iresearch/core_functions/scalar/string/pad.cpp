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

#include <algorithm>
#include <array>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/common/vector_operations/ternary_executor.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/function/scalar/string_common.hpp"

namespace duckdb {
namespace {

class Padding {
 public:
  void Load(ExpressionState& state, const string_t& fill) {
    if (fill == _fill) {
      return;
    }
    _fill = fill;
    const idx_t size = fill.GetSize();
    _characters = Utf8CharacterCount(fill.GetData(), size);
    if (size == 0 || size > _repeated.size()) {
      return;
    }
    _repeated_size = _repeated.size() - _repeated.size() % size;
    memcpy(_repeated.data(), fill.GetData(), size);
    FillRepeated(state, _repeated.data(), size, _repeated_size);
  }

  idx_t Bytes(idx_t characters) const {
    const idx_t size = _fill.GetSize();
    if (size == _characters) {
      return size == 0 ? 0 : characters;
    }
    return characters / _characters * size +
           Utf8PrefixCount(characters % _characters, _fill.GetData(), size)
             .first;
  }

  void Write(ExpressionState& state, char* target, idx_t bytes) const {
    const bool is_short = _fill.GetSize() <= _repeated.size();
    const char* const source = is_short ? _repeated.data() : _fill.GetData();
    const idx_t size = is_short ? _repeated_size : _fill.GetSize();
    memcpy(target, source, std::min(bytes, size));
    if (bytes > size) {
      FillRepeated(state, target, size, bytes);
    }
  }

 private:
  string_t _fill{uint32_t{0}};
  idx_t _characters = 0;
  idx_t _repeated_size = 0;
  std::array<char, 64> _repeated;
};

template<bool LEFT>
void PadFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  Padding padding;
  bool borrows = false;
  const auto pad = [&](const string_t& text, int32_t count,
                       const string_t& fill) {
    padding.Load(state, fill);
    const idx_t length = std::max<int32_t>(count, 0);
    const char* const data = text.GetData();
    const auto [kept, characters] =
      Utf8PrefixCount(length, data, text.GetSize());
    const auto added = padding.Bytes(length - characters);
    if (added == 0) {
      borrows |= kept > string_t::INLINE_LENGTH;
      return string_t(data, UnsafeNumericCast<uint32_t>(kept));
    }
    const auto size = kept + added;
    if (size > string_t::MAX_STRING_SIZE) {
      throw ObjectSizeException(
        "Cannot create a string of size: '%d' in %s, the maximum supported "
        "string size is: '%d'",
        size, LEFT ? "LPAD" : "RPAD", string_t::MAX_STRING_SIZE);
    }
    auto target = StringVector::EmptyString(result, size);
    char* const output = target.GetDataWriteable();
    padding.Write(state, LEFT ? output : output + kept, added);
    memcpy(LEFT ? output + added : output, data, kept);
    target.Finalize();
    return target;
  };
  if (args.ColumnCount() == 2) {
    BinaryExecutor::Execute<string_t, int32_t, string_t>(
      args.data[0], args.data[1], result,
      [&](const string_t& text, int32_t count) {
        return pad(text, count, string_t(" ", 1));
      });
  } else {
    TernaryExecutor::Execute<string_t, int32_t, string_t, string_t>(
      args.data[0], args.data[1], args.data[2], result, pad);
  }
  if (borrows) {
    StringVector::AddHeapReference(result, args.data[0]);
  }
}

template<bool LEFT>
ScalarFunctionSet PadFunctions() {
  ScalarFunction func({}, LogicalType::VARCHAR, PadFunction<LEFT>);
  func.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("count", LogicalType::INTEGER);
  func.SetFallible();
  ScalarFunctionSet set;
  set.AddFunction(func);
  func.GetSignature().AddParameter("character", LogicalType::VARCHAR);
  set.AddFunction(func);
  return set;
}

}  // namespace

ScalarFunctionSet LpadFun::GetFunctions() { return PadFunctions<true>(); }

ScalarFunctionSet RpadFun::GetFunctions() { return PadFunctions<false>(); }

}  // namespace duckdb
