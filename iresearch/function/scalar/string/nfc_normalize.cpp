#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/icu/text/text_normalizer.hpp"

namespace duckdb {

namespace {

struct NFCNormalizeOperator {
	template <typename INPUT_TYPE, typename RESULT_TYPE>
	static RESULT_TYPE Operation(const INPUT_TYPE &input, StringHeap &heap) {
		constexpr auto FORM = text::NormalizationForm::NFC;
		const auto view = input.AsView();
		if (text::Normalizer::IsNormalized(FORM, view)) {
			return input;
		}
		return WriteBoundedString(heap, view.size(), text::Normalizer::Utf8Bound(FORM, view.size()),
		                          [&](char *output) { return text::Normalizer::Normalize(FORM, view, output); });
	}
};

void NFCNormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);
	UnaryExecutor::ExecuteString<string_t, string_t, NFCNormalizeOperator>(args.data[0], result);
	StringVector::AddHeapReference(result, args.data[0]);
}

} // namespace

ScalarFunction NFCNormalizeFun::GetFunction() {
	ScalarFunction fun("nfc_normalize", {}, LogicalType::VARCHAR, NFCNormalizeFunction);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

} // namespace duckdb
