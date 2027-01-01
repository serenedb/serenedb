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

#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <utility>

#include "iresearch/types/bignum.hpp"
#include "iresearch/utils/bits/digits.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/scalar/string/digits.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

constexpr uint32_t kHexBits = 4;
constexpr uint32_t kBinaryBits = 1;

template<uint32_t DigitBits>
void BytesToDigits(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, [&](const string_t& input) {
      const auto bytes = input.AsView();
      auto digits = heap.EmptyString(bytes.size() * 8 / DigitBits);
      auto* out = digits.GetDataWriteable();
      if constexpr (DigitBits == kHexBits) {
        absl::BytesToHexStringInternal<true>(
          reinterpret_cast<const unsigned char*>(bytes.data()), out,
          bytes.size());
      } else {
        for (size_t i = 0; i != bytes.size(); ++i) {
          absl::big_endian::Store64(
            out + 8 * i,
            irs::EightDigits<DigitBits>(static_cast<uint8_t>(bytes[i])));
        }
      }
      digits.Finalize();
      return digits;
    });
}

template<uint32_t DigitBits>
IRS_NO_INLINE string_t WriteLongBignum(ArenaAllocator& arena,
                                       const bignum_t& value) {
  constexpr uint32_t kByteDigits = 8 / DigitBits;
  const auto sign = bignum::SignOf(value);
  const auto payload = value.data.AsView().substr(bignum::kHeaderBytes);
  const auto word_at = [&](size_t i) IRS_FORCE_INLINE {
    return absl::big_endian::Load64(payload.data() + i) ^ sign;
  };
  const auto top = word_at(0);
  const auto skipped = static_cast<uint32_t>(std::countl_zero(top)) / DigitBits;
  const auto size = (sign & 1) + payload.size() * kByteDigits - skipped;
  return StringVector::WriteToHeap(arena, size, [&](char* out) {
    *out = '-';
    out += sign & 1;
    WriteWord<DigitBits, true>(top << (skipped * DigitBits), out);
    out -= skipped;
    auto i = (payload.size() - 1) % 8 + 1;
    if constexpr (DigitBits == kHexBits) {
      using Block = std::array<unsigned char, sizeof(irs::simd::U64x4)>;
      for (; i + sizeof(Block) <= payload.size(); i += sizeof(Block)) {
        const auto block = std::bit_cast<Block>(
          irs::simd::Load<irs::simd::U64x4>(payload.data() + i) ^ sign);
        absl::BytesToHexStringInternal<true>(
          block.data(), out + i * kByteDigits, block.size());
      }
    }
    for (; i != payload.size(); i += 8) {
      WriteWord<DigitBits, true>(word_at(i), out + i * kByteDigits);
    }
    return size;
  });
}

template<uint32_t DigitBits>
void BignumToDigits(DataChunk& args, ExpressionState&, Vector& result) {
  auto& arena = StringVector::GetStringAllocator(result);
  UnaryExecutor::Execute<bignum_t, string_t>(
    args.data[0], result, [&](const bignum_t& value) IRS_FORCE_INLINE {
      if (!bignum::Fits<uhugeint_t>(value)) [[unlikely]] {
        return WriteLongBignum<DigitBits>(arena, value);
      }
      const auto [magnitude, sign] = bignum::ToSmall<uhugeint_t>(value);
      return WriteNumber<DigitBits, true>(arena, magnitude.ToUint128(),
                                          sign != 0);
    });
}

template<uint32_t DigitBits>
ScalarFunctionSet ToDigitsFunctions() {
  ScalarFunctionSet functions;
  const auto add = [&](const LogicalType& type, const char* name,
                       scalar_function_t function) {
    ScalarFunction overload({}, LogicalType::VARCHAR, std::move(function));
    overload.GetSignature().AddParameter(name, type);
    functions.AddFunction(std::move(overload));
  };
  add(LogicalType::VARCHAR, "string", BytesToDigits<DigitBits>);
  if constexpr (DigitBits == kHexBits) {
    add(LogicalType::BLOB, "blob", BytesToDigits<DigitBits>);
  }
  add(LogicalType::BIGNUM, "value", BignumToDigits<DigitBits>);
  add(LogicalType::BIGINT, "value", DigitsFunction<int64_t, DigitBits, true>);
  add(LogicalType::UBIGINT, "value", DigitsFunction<uint64_t, DigitBits, true>);
  add(LogicalType::HUGEINT, "value",
      DigitsFunction<hugeint_t, DigitBits, true>);
  add(LogicalType::UHUGEINT, "value",
      DigitsFunction<uhugeint_t, DigitBits, true>);
  return functions;
}

template<uint32_t DigitBits>
void DigitsToBytes(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, [&](const string_t& input) {
      const auto digits = input.AsView();
      auto bytes = heap.EmptyString((digits.size() * DigitBits + 7) / 8);
      auto* const out = data_ptr_cast(bytes.GetDataWriteable());
      const auto valid = DigitBits == kHexBits ? irs::HexToBytes(digits, out)
                                               : irs::BitsToBytes(digits, out);
      if (valid != digits.size()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG("Invalid input for ",
                                DigitBits == kHexBits ? "hex" : "binary",
                                " digit: ", digits.substr(valid, 1)));
      }
      bytes.Finalize();
      return bytes;
    });
}

template<uint32_t DigitBits>
ScalarFunction FromDigitsFunction() {
  ScalarFunction function({}, LogicalType::BLOB, DigitsToBytes<DigitBits>);
  function.GetSignature().AddParameter("value", LogicalType::VARCHAR);
  function.SetFallible();
  return function;
}

}  // namespace

ScalarFunctionSet HexFun::GetFunctions() {
  return ToDigitsFunctions<kHexBits>();
}

ScalarFunction UnhexFun::GetFunction() {
  return FromDigitsFunction<kHexBits>();
}

ScalarFunctionSet BinFun::GetFunctions() {
  return ToDigitsFunctions<kBinaryBits>();
}

ScalarFunction UnbinFun::GetFunction() {
  return FromDigitsFunction<kBinaryBits>();
}

}  // namespace duckdb
