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

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/text_words.hpp"
#include "server/function/scalar/compressed_materialization/functions.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"

namespace duckdb {
namespace {

using CompressedTypes =
  PhysicalTypeAxis<uint8_t, uint16_t, uint32_t, uint64_t, uhugeint_t>;

template<typename RESULT_TYPE>
inline RESULT_TYPE StringCompress(const string_t& input) {
  D_ASSERT(input.GetSize() < sizeof(RESULT_TYPE));
  if constexpr (sizeof(RESULT_TYPE) > sizeof(uint64_t)) {
    const auto words = irs::ordering::PackText<2>(input);
    return RESULT_TYPE(words[0], words[1]);
  } else {
    static constexpr auto UNUSED_BITS =
      8 * (sizeof(uint64_t) - sizeof(RESULT_TYPE));
    return RESULT_TYPE(absl::big_endian::Load64(input.GetPrefix()) >>
                         UNUSED_BITS |
                       input.GetSize());
  }
}

template<>
inline uint8_t StringCompress(const string_t& input) {
  D_ASSERT(input.GetSize() <= sizeof(uint8_t));
  return UnsafeNumericCast<uint8_t>(input.GetSize() +
                                    *const_data_ptr_cast(input.GetPrefix()));
}

template<typename RESULT_TYPE>
void StringCompressFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  UnaryExecutor::Execute<string_t, RESULT_TYPE>(args.data[0], result,
                                                StringCompress<RESULT_TYPE>,
                                                CMUtils::COMPRESS_ERRORS);
}

struct StringDecompressLocalState : public FunctionLocalState {
 public:
  explicit StringDecompressLocalState(ClientContext& context)
    : allocator(Allocator::Get(context)) {}

  static std::unique_ptr<FunctionLocalState> Init(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data) {
    return std::make_unique<StringDecompressLocalState>(state.GetContext());
  }

 public:
  ArenaAllocator allocator;
};

template<typename INPUT_TYPE>
inline string_t StringDecompress(const INPUT_TYPE& input,
                                 ArenaAllocator& allocator) {
  if constexpr (sizeof(INPUT_TYPE) <= sizeof(uint64_t)) {
    const auto le_input = absl::little_endian::FromHost(input);
    const auto bytes = const_data_ptr_cast(&le_input);
    string_t result(bytes[0]);
    const auto text = data_ptr_cast(result.GetPrefixWriteable());
    for (idx_t i = 0; i < sizeof(INPUT_TYPE); i++) {
      text[i] = bytes[sizeof(INPUT_TYPE) - 1 - i];
    }
    memset(text + sizeof(INPUT_TYPE) - 1, '\0',
           string_t::INLINE_LENGTH - sizeof(INPUT_TYPE) + 1);
    return result;
  } else {
    string_t result(static_cast<uint8_t>(input.lower));
    if (result.GetSize() <= string_t::INLINE_LENGTH) {
      const auto text = result.GetPrefixWriteable();
      absl::big_endian::Store64(text, input.upper);
      absl::big_endian::Store32(text + sizeof(uint64_t),
                                static_cast<uint32_t>(input.lower >> 32));
      return result;
    }
    const auto text = char_ptr_cast(allocator.Allocate(sizeof(INPUT_TYPE)));
    absl::big_endian::Store64(text, input.upper);
    absl::big_endian::Store64(text + sizeof(uint64_t), input.lower);
    result.SetPointer(text);
    memcpy(result.GetPrefixWriteable(), text, string_t::PREFIX_LENGTH);
    return result;
  }
}

template<>
inline string_t StringDecompress(const uint8_t& input,
                                 ArenaAllocator& allocator) {
  string_t result(uint32_t(input != 0));
  memset(result.GetPrefixWriteable(), '\0', string_t::INLINE_BYTES);
  if (input != 0) {
    *data_ptr_cast(result.GetPrefixWriteable()) = input - 1;
  }
  return result;
}

template<typename INPUT_TYPE>
void StringDecompressFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  auto& allocator = downCast<StringDecompressLocalState>(
                      *ExecuteFunctionState::GetFunctionState(state))
                      .allocator;
  allocator.Reset();
  UnaryExecutor::Execute<INPUT_TYPE, string_t>(
    args.data[0], result,
    [&](const INPUT_TYPE& input) {
      return StringDecompress<INPUT_TYPE>(input, allocator);
    },
    FunctionErrors::CANNOT_ERROR);
}

}  // namespace

ScalarFunction CMStringCompressFun::GetFunction(
  const LogicalType& result_type) {
  auto result = CMUtils::Create(
    CMUtils::NameFor("__internal_compress_string_", result_type),
    {LogicalType::VARCHAR}, result_type,
    irs::Resolve<CompressedTypes>(result_type.InternalType(),
                                  []<typename T> -> scalar_function_t {
                                    return StringCompressFunction<T>;
                                  }));
  result.SetErrorMode(CMUtils::COMPRESS_ERRORS);
  return result;
}

ScalarFunction CMStringDecompressFun::GetFunction(
  const LogicalType& input_type) {
  return CMUtils::Create(
    InternalDecompressStringFun::Name, {input_type}, LogicalType::VARCHAR,
    irs::Resolve<CompressedTypes>(input_type.InternalType(),
                                  []<typename T> -> scalar_function_t {
                                    return StringDecompressFunction<T>;
                                  }),
    StringDecompressLocalState::Init);
}

ScalarFunction InternalCompressStringUtinyintFun::GetFunction() {
  return CMStringCompressFun::GetFunction(LogicalType::UTINYINT);
}

ScalarFunction InternalCompressStringUsmallintFun::GetFunction() {
  return CMStringCompressFun::GetFunction(LogicalType::USMALLINT);
}

ScalarFunction InternalCompressStringUintegerFun::GetFunction() {
  return CMStringCompressFun::GetFunction(LogicalType::UINTEGER);
}

ScalarFunction InternalCompressStringUbigintFun::GetFunction() {
  return CMStringCompressFun::GetFunction(LogicalType::UBIGINT);
}

ScalarFunction InternalCompressStringUhugeintFun::GetFunction() {
  return CMStringCompressFun::GetFunction(LogicalType::UHUGEINT);
}

ScalarFunctionSet InternalDecompressStringFun::GetFunctions() {
  ScalarFunctionSet set{Identifier(Name)};
  for (const auto& input_type : CMUtils::StringTypes()) {
    set.AddFunction(CMStringDecompressFun::GetFunction(input_type));
  }
  return set;
}

}  // namespace duckdb
