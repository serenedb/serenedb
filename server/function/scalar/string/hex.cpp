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
#include <cstdint>
#include <limits>
#include <utility>

#include "iresearch/types/bignum.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/string/util.hpp"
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
        for (const char byte : bytes) {
          absl::little_endian::Store64(
            out, EightDigits<DigitBits>(static_cast<uint8_t>(byte)));
          out += 8;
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

}  // namespace

struct FromHexOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    auto data = input.GetData();
    auto size = input.GetSize();

    if (size > std::numeric_limits<uint32_t>::max()) {
      throw InvalidInputException(
        "Hexadecimal input length larger than 2^32 are not supported");
    }

    D_ASSERT(size <= std::numeric_limits<uint32_t>::max());
    auto buffer_size = (size + 1) / 2;

    // Allocate empty space
    auto target = heap.EmptyString(buffer_size);
    auto output = target.GetDataWriteable();

    // Treated as a single byte
    idx_t i = 0;
    if (size % 2 != 0) {
      *output = static_cast<char>(StringUtil::GetHexValue(data[i]));
      i++;
      output++;
    }

    for (; i < size; i += 2) {
      uint8_t major = StringUtil::GetHexValue(data[i]);
      uint8_t minor = StringUtil::GetHexValue(data[i + 1]);
      *output = static_cast<char>((major << 4) | minor);
      output++;
    }

    target.Finalize();
    return target;
  }
};

struct FromBinaryOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    auto data = input.GetData();
    auto size = input.GetSize();

    if (size > std::numeric_limits<uint32_t>::max()) {
      throw InvalidInputException(
        "Binary input length larger than 2^32 are not supported");
    }

    D_ASSERT(size <= std::numeric_limits<uint32_t>::max());
    auto buffer_size = (size + 7) / 8;

    // Allocate empty space
    auto target = heap.EmptyString(buffer_size);
    auto output = target.GetDataWriteable();

    // Treated as a single byte
    idx_t i = 0;
    if (size % 8 != 0) {
      uint8_t byte = 0;
      for (idx_t j = size % 8; j > 0; --j) {
        byte |= StringUtil::GetBinaryValue(data[i]) << (j - 1);
        i++;
      }
      *output = static_cast<char>(byte);  // binary eh
      output++;
    }

    while (i < size) {
      uint8_t byte = 0;
      for (idx_t j = 8; j > 0; --j) {
        byte |= StringUtil::GetBinaryValue(data[i]) << (j - 1);
        i++;
      }
      *output = static_cast<char>(byte);
      output++;
    }

    target.Finalize();
    return target;
  }
};

static void FromBinaryFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  D_ASSERT(args.ColumnCount() == 1);
  D_ASSERT(args.data[0].GetType().InternalType() == PhysicalType::VARCHAR);
  const auto& input = args.data[0];
  UnaryExecutor::ExecuteString<string_t, string_t, FromBinaryOperator>(input,
                                                                       result);
}

static void FromHexFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  D_ASSERT(args.ColumnCount() == 1);
  D_ASSERT(args.data[0].GetType().InternalType() == PhysicalType::VARCHAR);
  const auto& input = args.data[0];
  UnaryExecutor::ExecuteString<string_t, string_t, FromHexOperator>(input,
                                                                    result);
}

ScalarFunctionSet HexFun::GetFunctions() {
  return ToDigitsFunctions<kHexBits>();
}

ScalarFunction UnhexFun::GetFunction() {
  ScalarFunction function({}, LogicalType::BLOB, FromHexFunction);
  function.GetSignature().AddParameter("value", LogicalType::VARCHAR);
  function.SetFallible();
  return function;
}

ScalarFunctionSet BinFun::GetFunctions() {
  return ToDigitsFunctions<kBinaryBits>();
}

ScalarFunction UnbinFun::GetFunction() {
  ScalarFunction function({}, LogicalType::BLOB, FromBinaryFunction);
  function.GetSignature().AddParameter("value", LogicalType::VARCHAR);
  function.SetFallible();
  return function;
}

}  // namespace duckdb
