#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/function/scalar/string_common.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"

#include "iresearch/analysis/text/case/case.hpp"
#include "iresearch/utils/utf8_utils.hpp"

#include <absl/strings/match.h>

namespace duckdb {
namespace {

template <bool IS_UPPER>
IRS_NO_INLINE string_t ConvertCase(const string_t &input, StringHeap &heap) {
	const auto view = input.AsView();
	if (input.IsInlined()) {
		string_t converted;
		if (irs::analysis::casing::CaseConvertTermViewUtf8<!IS_UPPER>(input, converted)) {
			return converted;
		}
	} else if (irs::utf8_utils::AsciiPrefix(view.data(), view.size()) == view.size()) {
		return irs::analysis::casing::CaseConvertTermAscii<!IS_UPPER>(input, heap.GetAllocator());
	}
	return WriteBoundedString(heap, view.size(), irs::analysis::casing::CaseConvertUtf8Bound(view.size()),
	                          [&](char *output) {
		                          return irs::analysis::casing::CaseConvertUtf8<!IS_UPPER>(
		                              view, reinterpret_cast<irs::byte_type *>(output));
	                          });
}

template <bool IS_UPPER>
struct CaseConvertOperator {
	template <typename INPUT_TYPE, typename RESULT_TYPE>
	static RESULT_TYPE Operation(const INPUT_TYPE &input, StringHeap &heap) {
		using irs::analysis::casing::kCasedLeads;
		if (input.IsInlined() && !irs::analysis::classify::HasLead(input, kCasedLeads<!IS_UPPER>)) {
			return irs::analysis::casing::CaseConvertTermViewAscii<!IS_UPPER>(input);
		}
		return ConvertCase<IS_UPPER>(input, heap);
	}
};

template <bool IS_UPPER>
void CaseConvertFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	UnaryExecutor::ExecuteString<string_t, string_t, CaseConvertOperator<IS_UPPER>>(args.data[0], result);
}

template <bool IS_UPPER>
struct CaseConvertOperatorASCII {
	template <typename INPUT_TYPE, typename RESULT_TYPE>
	static RESULT_TYPE Operation(const INPUT_TYPE &input, StringHeap &heap) {
		return irs::analysis::casing::CaseConvertTermAscii<!IS_UPPER>(input, heap.GetAllocator());
	}
};

template <bool IS_UPPER>
void CaseConvertFunctionASCII(DataChunk &args, ExpressionState &state, Vector &result) {
	UnaryExecutor::ExecuteString<string_t, string_t, CaseConvertOperatorASCII<IS_UPPER>>(args.data[0], result);
}

template <bool IS_UPPER>
std::unique_ptr<BaseStatistics> CaseConvertPropagateStats(ClientContext &context, FunctionStatisticsInput &input) {
	auto &child_stats = input.child_stats;
	auto &expr = input.expr;
	D_ASSERT(child_stats.size() == 1);
	// can only propagate stats if the children have stats
	if (!StringStats::CanContainUnicode(child_stats[0])) {
		expr.FunctionMutable().SetFunctionCallback(CaseConvertFunctionASCII<IS_UPPER>);
	}
	// case conversion is not order- or length-preserving, but it never turns a valid string into NULL
	auto result = StringStats::CreateUnknown(expr.GetReturnType());
	result.CopyValidity(child_stats[0]);
	if (!StringStats::HasMinMax(child_stats[0])) {
		return result.ToUnique();
	}
	// All values share the common prefix of min and max; case conversion preserves this property.
	auto min = StringStats::Min(child_stats[0]);
	auto max = StringStats::Max(child_stats[0]);
	const bool is_exact = min == max && StringStats::GetMinType(child_stats[0]) == StringStatsType::EXACT_STATS &&
	                      StringStats::GetMaxType(child_stats[0]) == StringStatsType::EXACT_STATS;
	if (!is_exact) {
		min = min.substr(0, absl::FindLongestCommonPrefix(min, max).size());
		// truncated stats can end in the middle of a character - only complete ones can be converted
		size_t invalid_pos = 0;
		if (irs::utf8_utils::Analyze(min.data(), min.size(), nullptr, &invalid_pos) ==
		    irs::utf8_utils::UnicodeType::Invalid) {
			min = min.substr(0, invalid_pos);
		}
		if (min.empty()) {
			return result.ToUnique();
		}
	}
	std::string converted;
	converted.resize_and_overwrite(irs::analysis::casing::CaseConvertUtf8Bound(min.size()), [&](char *data, size_t) {
		return irs::analysis::casing::CaseConvertUtf8<!IS_UPPER>(min, reinterpret_cast<irs::byte_type *>(data));
	});
	auto stats_type = is_exact ? StringStatsType::EXACT_STATS : StringStatsType::TRUNCATED_STATS;
	// case conversion can lengthen a string beyond what the stats can store
	if (converted.size() > StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE) {
		converted.resize(StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE);
		stats_type = StringStatsType::TRUNCATED_STATS;
	}
	StringStats::SetMin(result, string_t(converted), stats_type);
	StringStats::SetMax(result, string_t(converted), stats_type);
	return result.ToUnique();
}

} // namespace

ScalarFunction LowerFun::GetFunction() {
	ScalarFunction fun("lower", {}, LogicalType::VARCHAR, CaseConvertFunction<false>, nullptr,
	                   CaseConvertPropagateStats<false>);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

ScalarFunction UpperFun::GetFunction() {
	ScalarFunction fun("upper", {}, LogicalType::VARCHAR, CaseConvertFunction<true>, nullptr,
	                   CaseConvertPropagateStats<true>);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

} // namespace duckdb
