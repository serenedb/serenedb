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

#include <ctype.h>
#include <string.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {

static constexpr idx_t REPLACE_CHECK_BYTES = 1 << 20;

static bool FindNeedles(ExpressionState& state, const string_t& haystack,
                        const string_t& needle,
                        const re2::LiteralFinder& finder,
                        irs::TrackedVector<idx_t>& positions) {
  auto input_haystack = const_uchar_ptr_cast(haystack.GetData());
  auto size_haystack = haystack.GetSize();
  auto input_needle = const_uchar_ptr_cast(needle.GetData());
  auto size_needle = needle.GetSize();
  positions.clear();
  idx_t pos = 0;
  idx_t unchecked = 0;
  while (size_haystack - pos >= size_needle) {
    auto found = FindStrInStr(input_haystack + pos, size_haystack - pos,
                              input_needle, size_needle, finder);
    if (found == DConstants::INVALID_INDEX) {
      break;
    }
    positions.push_back(pos + found);
    pos += found + size_needle;
    unchecked += found + size_needle;
    if (unchecked >= REPLACE_CHECK_BYTES) {
      state.InterruptCheck();
      unchecked = 0;
    }
  }
  return !positions.empty();
}

static string_t WriteReplaced(const string_t& haystack, const string_t& needle,
                              const string_t& thread,
                              std::span<const idx_t> positions,
                              Vector& result) {
  auto haystack_data = haystack.GetData();
  auto haystack_size = haystack.GetSize();
  auto needle_size = needle.GetSize();
  auto thread_data = thread.GetData();
  auto thread_size = thread.GetSize();
  auto result_size = haystack_size - positions.size() * needle_size +
                     positions.size() * thread_size;
  if (result_size > string_t::MAX_STRING_SIZE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Cannot create a string of size: '", result_size,
              "' in REPLACE, the maximum supported string size is: '",
              string_t::MAX_STRING_SIZE, "'"));
  }
  auto target = StringVector::EmptyString(result, result_size);
  auto out = target.GetDataWriteable();
  idx_t copied = 0;
  for (auto position : positions) {
    memcpy(out, haystack_data + copied, position - copied);
    out += position - copied;
    memcpy(out, thread_data, thread_size);
    out += thread_size;
    copied = position + needle_size;
  }
  memcpy(out, haystack_data + copied, haystack_size - copied);
  target.Finalize();
  return target;
}

static void ReplaceFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  const auto& haystack_vector = args.data[0];
  const auto& needle_vector = args.data[1];
  const auto& thread_vector = args.data[2];

  const bool constant_needle =
    needle_vector.GetVectorType() == VectorType::CONSTANT_VECTOR &&
    !ConstantVector::IsNull(needle_vector);
  re2::LiteralFinder constant_finder;
  if (constant_needle) {
    const auto& needle = ConstantVector::GetData<string_t>(needle_vector)[0];
    constant_finder =
      re2::LiteralFinder(absl::string_view(needle.GetData(), needle.GetSize()));
  }
  irs::TrackedVector<idx_t> positions;
  TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
    haystack_vector, needle_vector, thread_vector, result,
    [&](const string_t& input_string, const string_t& needle_string,
        const string_t& thread_string) {
      const auto size_needle = needle_string.GetSize();
      if (size_needle == 0 || input_string.GetSize() < size_needle) {
        return input_string;
      }
      const auto finder = constant_needle
                            ? constant_finder
                            : re2::LiteralFinder(absl::string_view(
                                needle_string.GetData(), size_needle));
      if (!FindNeedles(state, input_string, needle_string, finder, positions)) {
        return input_string;
      }
      return WriteReplaced(input_string, needle_string, thread_string,
                           positions, result);
    });
  StringVector::AddHeapReference(result, haystack_vector);
}

ScalarFunction ReplaceFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::VARCHAR, ReplaceFunction);
  fun.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("source", LogicalType::VARCHAR)
    .AddParameter("target", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
