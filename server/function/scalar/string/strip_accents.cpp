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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/normalizer.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {

idx_t DecodeCodepoint(const char* input, idx_t size, int32_t& codepoint) {
  D_ASSERT(size > 0);
  uint32_t decoded;
  const auto bytes = irs::utf8_utils::DecodeWellFormed(input, size, decoded);
  if (bytes == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Invalid UTF-8 encountered in DecodeCodepoint"));
  }
  codepoint = static_cast<int32_t>(decoded);
  return bytes;
}

namespace {

IRS_NO_INLINE string_t StripAccents(const string_t& input, StringHeap& heap) {
  const auto view = input.AsView();
  if (irs::utf8_utils::IsAscii(view.data(), view.size())) {
    return input;
  }
  bool unchanged = false;
  auto stripped = WriteBoundedString(
    heap, view.size(), text::Normalizer::StripMarksBound(view.size()),
    [&](char* output) {
      const auto length = text::Normalizer::StripMarks(view, output);
      unchanged = std::string_view{output, length} == view;
      return unchanged ? 0 : length;
    });
  return unchanged ? input : stripped;
}

struct StripAccentsOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    const auto& leads = text::UNSAFE_LEAD_CLASSES[text::STRIP_MODE];
    if (input.IsInlined() && !irs::analysis::classify::HasLead(input, leads)) {
      return input;
    }
    return StripAccents(input, heap);
  }
};

void StripAccentsFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  D_ASSERT(args.ColumnCount() == 1);
  UnaryExecutor::ExecuteString<string_t, string_t, StripAccentsOperator>(
    args.data[0], result);
  StringVector::AddHeapReference(result, args.data[0]);
}

}  // namespace

ScalarFunction StripAccentsFun::GetFunction() {
  ScalarFunction fun("strip_accents", {}, LogicalType::VARCHAR,
                     StripAccentsFunction);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
