#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/utils/distance/jaro_winkler.hpp"

#include <array>

namespace duckdb {
namespace {

template <bool WINKLER>
double Similarity(const string_t &s1, const string_t &s2, double score_cutoff) {
	return WINKLER ? irs::JaroWinklerSimilarity(s1.AsView(), s2.AsView(), score_cutoff)
	               : irs::JaroSimilarity(s1.AsView(), s2.AsView(), score_cutoff);
}

template <typename F>
void ForEachRow(DataChunk &args, Vector &result, F &&similarity) {
	D_ASSERT(args.ColumnCount() == 2 || args.ColumnCount() == 3);
	const auto count = args.size();
	const bool with_cutoff = args.ColumnCount() == 3;
	std::array<UnifiedVectorFormat, 3> formats;
	for (idx_t i = 0; i < args.ColumnCount(); ++i) {
		args.data[i].ToUnifiedFormat(formats[i]);
	}
	const auto *lefts = UnifiedVectorFormat::GetData<string_t>(formats[0]);
	const auto *rights = UnifiedVectorFormat::GetData<string_t>(formats[1]);
	const auto *cutoffs = with_cutoff ? UnifiedVectorFormat::GetData<double>(formats[2]) : nullptr;
	result.SetVectorType(VectorType::FLAT_VECTOR);
	if (result.size() != count) {
		FlatVector::SetSize(result, count);
	}
	auto *out = FlatVector::GetDataMutable<double>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	validity.Reset(count);
	const bool nulls = formats[0].validity.CanHaveNull() || formats[1].validity.CanHaveNull() ||
	                   (with_cutoff && formats[2].validity.CanHaveNull());
	for (idx_t row = 0; row < count; ++row) {
		const auto left = formats[0].sel->get_index(row);
		const auto right = formats[1].sel->get_index(row);
		const auto cutoff = with_cutoff ? formats[2].sel->get_index(row) : 0;
		if (nulls && (!formats[0].validity.RowIsValid(left) || !formats[1].validity.RowIsValid(right) ||
		              (with_cutoff && !formats[2].validity.RowIsValid(cutoff)))) {
			validity.SetInvalid(row);
			continue;
		}
		out[row] = similarity(lefts[left], rights[right], with_cutoff ? cutoffs[cutoff] : 0.0);
	}
}

template <bool WINKLER>
void TemplatedJaroWinklerFunction(DataChunk &args, ExpressionState &, Vector &result) {
	const bool arg0_constant = args.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR;
	const bool arg1_constant = args.data[1].GetVectorType() == VectorType::CONSTANT_VECTOR;
	if (arg0_constant == arg1_constant) {
		ForEachRow(args, result, [](const string_t &s1, const string_t &s2, double score_cutoff) {
			return Similarity<WINKLER>(s1, s2, score_cutoff);
		});
		return;
	}
	const auto val = args.data[arg0_constant ? 0 : 1].GetValue(0);
	if (val.IsNull()) {
		FlatVector::ValidityMutable(result).SetAllInvalid(args.size());
		return;
	}
	const irs::JaroPattern pattern(StringValue::Get(val));
	const auto match = [&](const string_t &text, double score_cutoff) {
		return WINKLER ? pattern.JaroWinkler(text.AsView(), score_cutoff) : pattern.Jaro(text.AsView(), score_cutoff);
	};
	if (arg0_constant) {
		ForEachRow(args, result,
		           [&](const string_t &, const string_t &text, double score_cutoff) { return match(text, score_cutoff); });
	} else {
		ForEachRow(args, result,
		           [&](const string_t &text, const string_t &, double score_cutoff) { return match(text, score_cutoff); });
	}
}

} // namespace

ScalarFunctionSet JaroSimilarityFun::GetFunctions() {
	ScalarFunctionSet jaro;

	auto fun = ScalarFunction({}, LogicalType::DOUBLE, TemplatedJaroWinklerFunction<false>);
	fun.GetSignature().AddParameter("s1", LogicalType::VARCHAR).AddParameter("s2", LogicalType::VARCHAR);
	jaro.AddFunction(fun);

	fun = ScalarFunction({}, LogicalType::DOUBLE, TemplatedJaroWinklerFunction<false>);
	fun.GetSignature()
	    .AddParameter("s1", LogicalType::VARCHAR)
	    .AddParameter("s2", LogicalType::VARCHAR)
	    .AddParameter("score_cutoff", LogicalType::DOUBLE);
	jaro.AddFunction(fun);
	return jaro;
}

ScalarFunctionSet JaroWinklerSimilarityFun::GetFunctions() {
	ScalarFunctionSet jaroWinkler;

	auto fun = ScalarFunction({}, LogicalType::DOUBLE, TemplatedJaroWinklerFunction<true>);
	fun.GetSignature().AddParameter("s1", LogicalType::VARCHAR).AddParameter("s2", LogicalType::VARCHAR);
	jaroWinkler.AddFunction(fun);

	fun = ScalarFunction({}, LogicalType::DOUBLE, TemplatedJaroWinklerFunction<true>);
	fun.GetSignature()
	    .AddParameter("s1", LogicalType::VARCHAR)
	    .AddParameter("s2", LogicalType::VARCHAR)
	    .AddParameter("score_cutoff", LogicalType::DOUBLE);
	jaroWinkler.AddFunction(fun);
	return jaroWinkler;
}

} // namespace duckdb
