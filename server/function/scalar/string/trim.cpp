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

#include <string.h>

#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/fast_trim.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {

template<bool LTRIM, bool RTRIM>
static void UnaryTrimFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  FastTrim::Execute(args.data[0], result, LTRIM, RTRIM);
}

static void GetIgnoredCodepoints(
  const string_t& ignored,
  irs::TrackedFlatHashSet<int32_t>& ignored_codepoints) {
  auto dataptr = ignored.GetData();
  auto size = ignored.GetSize();
  idx_t pos = 0;
  while (pos < size) {
    int32_t codepoint;
    pos += DecodeCodepoint(dataptr + pos, size - pos, codepoint);
    ignored_codepoints.insert(codepoint);
  }
}

template<bool LTRIM, bool RTRIM>
static void BinaryTrimFunction(DataChunk& input, ExpressionState& state,
                               Vector& result) {
  irs::TrackedFlatHashSet<int32_t> ignored_codepoints;
  string_t previous{};
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    input.data[0], input.data[1], result,
    [&](const string_t& input, const string_t& ignored) {
      auto data = input.GetData();
      auto size = input.GetSize();

      if (ignored != previous) {
        ignored_codepoints.clear();
        GetIgnoredCodepoints(ignored, ignored_codepoints);
        previous = ignored;
      }

      int32_t codepoint;

      // Find the first character that is not left trimmed
      idx_t begin = 0;
      if constexpr (LTRIM) {
        while (begin < size) {
          auto bytes = DecodeCodepoint(data + begin, size - begin, codepoint);
          if (ignored_codepoints.find(codepoint) == ignored_codepoints.end()) {
            break;
          }
          begin += bytes;
        }
      }

      // Find the last character that is not right trimmed
      idx_t end;
      if constexpr (RTRIM) {
        end = begin;
        for (auto next = begin; next < size;) {
          next += DecodeCodepoint(data + next, size - next, codepoint);
          if (ignored_codepoints.find(codepoint) == ignored_codepoints.end()) {
            end = next;
          }
        }
      } else {
        end = size;
      }

      // Copy the trimmed string
      auto target = StringVector::EmptyString(result, end - begin);
      auto output = target.GetDataWriteable();
      memcpy(output, data + begin, end - begin);

      target.Finalize();
      return target;
    });
}

ScalarFunctionSet TrimFun::GetFunctions() {
  ScalarFunctionSet trim;
  ScalarFunction unary({}, LogicalType::VARCHAR, UnaryTrimFunction<true, true>);
  unary.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  trim.AddFunction(unary);

  ScalarFunction binary({}, LogicalType::VARCHAR,
                        BinaryTrimFunction<true, true>);
  binary.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("characters", LogicalType::VARCHAR);
  trim.AddFunction(binary);
  return trim;
}

ScalarFunctionSet LtrimFun::GetFunctions() {
  ScalarFunctionSet ltrim;
  ScalarFunction unary({}, LogicalType::VARCHAR,
                       UnaryTrimFunction<true, false>);
  unary.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  ltrim.AddFunction(unary);

  ScalarFunction binary({}, LogicalType::VARCHAR,
                        BinaryTrimFunction<true, false>);
  binary.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("characters", LogicalType::VARCHAR);
  ltrim.AddFunction(binary);
  return ltrim;
}

ScalarFunctionSet RtrimFun::GetFunctions() {
  ScalarFunctionSet rtrim;
  ScalarFunction unary({}, LogicalType::VARCHAR,
                       UnaryTrimFunction<false, true>);
  unary.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  rtrim.AddFunction(unary);

  ScalarFunction binary({}, LogicalType::VARCHAR,
                        BinaryTrimFunction<false, true>);
  binary.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("characters", LogicalType::VARCHAR);
  rtrim.AddFunction(binary);
  return rtrim;
}

}  // namespace duckdb
