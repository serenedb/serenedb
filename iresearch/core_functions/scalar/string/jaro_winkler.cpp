#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/utils/jaro_winkler.hpp"

namespace duckdb {
namespace {

template <bool WINKLER>
double Similarity(const string_t &s1, const string_t &s2, double score_cutoff) {
	return WINKLER ? irs::JaroWinklerSimilarity(s1.AsView(), s2.AsView(), score_cutoff)
	               : irs::JaroSimilarity(s1.AsView(), s2.AsView(), score_cutoff);
}

template <bool WINKLER>
void CachedFunction(Vector &constant, Vector &other, Vector &result, DataChunk &args) {
	auto val = constant.GetValue(0);
	if (val.IsNull()) {
		auto &result_validity = FlatVector::ValidityMutable(result);
		result_validity.SetAllInvalid(other.size());
		return;
	}

	const irs::JaroPattern pattern(StringValue::Get(val));
	const auto similarity = [&](const string_t &other_str, double score_cutoff) {
		return WINKLER ? pattern.JaroWinkler(other_str.AsView(), score_cutoff)
		               : pattern.Jaro(other_str.AsView(), score_cutoff);
	};

	D_ASSERT(args.ColumnCount() == 2 || args.ColumnCount() == 3);
	if (args.ColumnCount() == 2) {
		UnaryExecutor::Execute<string_t, double>(other, result,
		                                         [&](const string_t &other_str) { return similarity(other_str, 0); });
	} else {
		BinaryExecutor::Execute<string_t, double_t, double>(other, args.data[2], result, similarity);
	}
}

template <bool WINKLER>
void TemplatedJaroWinklerFunction(DataChunk &args, ExpressionState &, Vector &result) {
	bool arg0_constant = args.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR;
	bool arg1_constant = args.data[1].GetVectorType() == VectorType::CONSTANT_VECTOR;
	if (!(arg0_constant ^ arg1_constant)) {
		D_ASSERT(args.ColumnCount() == 2 || args.ColumnCount() == 3);
		if (args.ColumnCount() == 2) {
			BinaryExecutor::Execute<string_t, string_t, double>(
			    args.data[0], args.data[1], result,
			    [&](const string_t &s1, const string_t &s2) { return Similarity<WINKLER>(s1, s2, 0.0); });
		} else {
			TernaryExecutor::Execute<string_t, string_t, double_t, double>(args.data[0], args.data[1], args.data[2],
			                                                               result, Similarity<WINKLER>);
		}
		return;
	}

	if (arg0_constant) {
		CachedFunction<WINKLER>(args.data[0], args.data[1], result, args);
	} else {
		CachedFunction<WINKLER>(args.data[1], args.data[0], result, args);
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
