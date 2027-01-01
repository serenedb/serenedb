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

#include <algorithm>
#include <array>

#include "iresearch/types/string_copy.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {
namespace {

class Padding {
 public:
  void Load(const string_t& fill) {
    if (fill == _fill) {
      return;
    }
    _fill = fill;
    _characters = Length<string_t, idx_t>(fill);
    _repeated_size = 0;
  }

  idx_t Bytes(idx_t characters) const {
    const idx_t size = _fill.GetSize();
    if (size == _characters || characters == 0) {
      return size == 0 ? 0 : characters;
    }
    return characters / _characters * size +
           Utf8CharacterOffset(_fill.GetData(), size, characters % _characters);
  }

  string_t Inlined(ExpressionState& state, idx_t bytes) {
    Repeat(state, string_t::INLINE_LENGTH);
    string_t result;
    result.SetInlined(_repeated.data(), UnsafeNumericCast<uint32_t>(bytes));
    return result;
  }

  void WriteWithSlack(ExpressionState& state, char* target, idx_t bytes) {
    Repeat(state, bytes);
    if (bytes > _repeated.size()) [[unlikely]] {
      WriteLong(state, target, bytes);
      return;
    }
    for (idx_t at = 0; at < bytes; at += STRING_COPY_SLACK) {
      memcpy(target + at, _repeated.data() + at, STRING_COPY_SLACK);
    }
  }

 private:
  [[gnu::always_inline]] void Repeat(ExpressionState& state, idx_t bytes) {
    if (_repeated_size < std::min<idx_t>(bytes, _repeated.size()))
      [[unlikely]] {
      _repeated_size =
        bytes <= STRING_COPY_SLACK ? STRING_COPY_SLACK : _repeated.size();
      Fill(state, _repeated.data(), _repeated_size);
    }
  }

  IRS_NO_INLINE void Fill(ExpressionState& state, char* target,
                          idx_t bytes) const {
    const idx_t size = _fill.GetSize();
    memcpy(target, _fill.GetData(), std::min(size, bytes));
    FillRepeated(state, target, size, bytes);
  }

  IRS_NO_INLINE void WriteLong(ExpressionState& state, char* target,
                               idx_t bytes) const {
    const idx_t size = _fill.GetSize();
    if (size == 1 || size > _repeated.size()) {
      Fill(state, target, bytes);
      return;
    }
    memcpy(target, _repeated.data(), _repeated.size());
    FillRepeated(state, target, _repeated.size() - _repeated.size() % size,
                 bytes);
  }

  string_t _fill{uint32_t{0}};
  idx_t _characters = 0;
  idx_t _repeated_size = 0;
  std::array<char, 512> _repeated;
};

template<bool LEFT>
void PadFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  Padding padding;
  bool borrows = false;
  const auto pad = [&](const string_t& text, int32_t count,
                       const string_t& fill) {
    padding.Load(fill);
    const idx_t length = std::max<int32_t>(count, 0);
    const idx_t size = text.GetSize();
    const auto [kept, characters] =
      size <= length ? std::pair{size, Length<string_t, idx_t>(text)}
                     : Utf8PrefixCount(length, text.GetData(), size);
    const auto added = padding.Bytes(length - characters);
    if (added == 0) {
      borrows |= kept > string_t::INLINE_LENGTH;
      return kept == size
               ? text
               : string_t(text.GetData(), UnsafeNumericCast<uint32_t>(kept));
    }
    SDB_ASSERT(kept == size);
    const auto total = size + added;
    if (total <= string_t::INLINE_LENGTH) {
      const auto inlined = padding.Inlined(state, added);
      return LEFT ? ConcatInlined(inlined, text) : ConcatInlined(text, inlined);
    }
    if (total > string_t::MAX_STRING_SIZE) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("Cannot create a string of size: '", total,
                              "' in ", LEFT ? "LPAD" : "RPAD",
                              ", the maximum supported string size is: '",
                              string_t::MAX_STRING_SIZE, "'"));
    }
    return WriteBoundedString(
      StringVector::GetStringHeap(result), total, total + STRING_COPY_SLACK,
      [&](char* output) {
        if constexpr (LEFT) {
          padding.WriteWithSlack(state, output, added);
          CopyStringWithSlack(data_ptr_cast(output + added), text);
        } else {
          CopyStringWithSlack(data_ptr_cast(output), text);
          padding.WriteWithSlack(state, output + size, added);
        }
        return total;
      });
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
