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

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include <bitset>

#include "iresearch/analysis/text/case/case.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/icu/properties/unicode_properties.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/utils/utf8_character_utils.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {
namespace {

template<bool IS_UPPER>
IRS_NO_INLINE string_t ConvertCase(const string_t& input, StringHeap& heap) {
  const auto view = input.AsView();
  if (input.IsInlined()) {
    string_t converted;
    if (irs::analysis::casing::CaseConvertTermViewUtf8<!IS_UPPER>(input,
                                                                  converted)) {
      return converted;
    }
  } else if (irs::utf8_utils::AsciiPrefix(view.data(), view.size()) ==
             view.size()) {
    return irs::analysis::casing::CaseConvertTermAscii<!IS_UPPER>(
      input, heap.GetAllocator());
  }
  return WriteBoundedString(
    heap, view.size(), irs::analysis::casing::CaseConvertUtf8Bound(view.size()),
    [&](char* output) {
      return irs::analysis::casing::CaseConvertUtf8<!IS_UPPER>(
        view, reinterpret_cast<irs::byte_type*>(output));
    });
}

template<bool IS_UPPER>
struct CaseConvertOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    using irs::analysis::casing::kCasedLeads;
    if (input.IsInlined() &&
        !irs::analysis::classify::HasLead(input, kCasedLeads<!IS_UPPER>)) {
      return irs::analysis::casing::CaseConvertTermViewAscii<!IS_UPPER>(input);
    }
    return ConvertCase<IS_UPPER>(input, heap);
  }
};

template<bool IS_UPPER>
void CaseConvertFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  UnaryExecutor::ExecuteString<string_t, string_t,
                               CaseConvertOperator<IS_UPPER>>(args.data[0],
                                                              result);
}

template<bool IS_UPPER>
struct CaseConvertOperatorASCII {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    return irs::analysis::casing::CaseConvertTermAscii<!IS_UPPER>(
      input, heap.GetAllocator());
  }
};

template<bool IS_UPPER>
void CaseConvertFunctionASCII(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  UnaryExecutor::ExecuteString<string_t, string_t,
                               CaseConvertOperatorASCII<IS_UPPER>>(args.data[0],
                                                                   result);
}

template<bool IS_UPPER>
std::unique_ptr<BaseStatistics> CaseConvertPropagateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;
  D_ASSERT(child_stats.size() == 1);
  // can only propagate stats if the children have stats
  if (!StringStats::CanContainUnicode(child_stats[0])) {
    expr.FunctionMutable().SetFunctionCallback(
      CaseConvertFunctionASCII<IS_UPPER>);
  }
  // case conversion is not order- or length-preserving, but it never turns a
  // valid string into NULL
  auto result = StringStats::CreateUnknown(expr.GetReturnType());
  result.CopyValidity(child_stats[0]);
  if (!StringStats::HasMinMax(child_stats[0])) {
    return result.ToUnique();
  }
  // All values share the common prefix of min and max; case conversion
  // preserves this property.
  auto min = StringStats::Min(child_stats[0]);
  auto max = StringStats::Max(child_stats[0]);
  const bool is_exact =
    min == max &&
    StringStats::GetMinType(child_stats[0]) == StringStatsType::EXACT_STATS &&
    StringStats::GetMaxType(child_stats[0]) == StringStatsType::EXACT_STATS;
  if (!is_exact) {
    min = min.substr(0, absl::FindLongestCommonPrefix(min, max).size());
    // truncated stats can end in the middle of a character - only complete ones
    // can be converted
    size_t invalid_pos = 0;
    if (irs::utf8_utils::Analyze(min.data(), min.size(), nullptr,
                                 &invalid_pos) ==
        irs::utf8_utils::UnicodeType::Invalid) {
      min = min.substr(0, invalid_pos);
    }
    if (min.empty()) {
      return result.ToUnique();
    }
  }
  std::string converted;
  converted.resize_and_overwrite(
    irs::analysis::casing::CaseConvertUtf8Bound(min.size()),
    [&](char* data, size_t) {
      return irs::analysis::casing::CaseConvertUtf8<!IS_UPPER>(
        min, reinterpret_cast<irs::byte_type*>(data));
    });
  auto stats_type =
    is_exact ? StringStatsType::EXACT_STATS : StringStatsType::TRUNCATED_STATS;
  // case conversion can lengthen a string beyond what the stats can store
  if (converted.size() > StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE) {
    converted.resize(StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE);
    stats_type = StringStatsType::TRUNCATED_STATS;
  }
  StringStats::SetMin(result, string_t(converted), stats_type);
  StringStats::SetMax(result, string_t(converted), stats_type);
  return result.ToUnique();
}

using CharacterSet = std::bitset<irs::utf8_utils::kMaxChar32 + 1>;

const CharacterSet& LettersAndDigits() {
  static const auto characters = [] {
    auto result = std::make_unique<CharacterSet>();
    std::vector<text::PropertyRange> ranges;
    const bool known = text::UnicodeProperties::Lookup("alnum", ranges);
    SDB_ASSERT(known);
    for (const auto& range : ranges) {
      for (auto c = range.first; c <= range.last; c++) {
        result->set(c);
      }
    }
    return result;
  }();
  return *characters;
}

size_t CapitalizeWords(std::string_view input, char* output) {
  const auto& letters_and_digits = LettersAndDigits();
  auto it = const_data_ptr_cast(input.data());
  const auto end = it + input.size();
  auto out = output;
  bool in_word = false;
  while (it != end) {
    if (*it < 0x80) {
      const auto c =
        in_word ? absl::ascii_tolower(*it) : absl::ascii_toupper(*it);
      in_word = absl::ascii_isalnum(c);
      *out++ = c;
      it++;
      continue;
    }
    auto c = irs::utf8_utils::ToChar32(it);
    c = in_word ? irs::utf8_utils::CharToLowerSimple(c)
                : irs::utf8_utils::CharToUpperSimple(c);
    in_word = letters_and_digits[c];
    out += irs::utf8_utils::FromChar32(c, out);
  }
  return out - output;
}

struct InitcapOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    const auto view = input.AsView();
    return WriteBoundedString(
      heap, view.size(),
      irs::analysis::casing::CaseConvertUtf8Bound(view.size()),
      [&](char* output) { return CapitalizeWords(view, output); });
  }
};

void InitcapFunction(DataChunk& args, ExpressionState&, Vector& result) {
  UnaryExecutor::ExecuteString<string_t, string_t, InitcapOperator>(
    args.data[0], result);
}

}  // namespace

ScalarFunction InitcapFun::GetFunction() {
  ScalarFunction fun("initcap", {}, LogicalType::VARCHAR, InitcapFunction);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return fun;
}

ScalarFunction LowerFun::GetFunction() {
  ScalarFunction fun("lower", {}, LogicalType::VARCHAR,
                     CaseConvertFunction<false>, nullptr,
                     CaseConvertPropagateStats<false>);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return fun;
}

ScalarFunction UpperFun::GetFunction() {
  ScalarFunction fun("upper", {}, LogicalType::VARCHAR,
                     CaseConvertFunction<true>, nullptr,
                     CaseConvertPropagateStats<true>);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
