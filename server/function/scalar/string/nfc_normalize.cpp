#include "server/function/scalar/string/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/utils/icu/normalizer.hpp"

namespace duckdb {

namespace {

constexpr auto FORM = text::NormalizationForm::NFC;

IRS_NO_INLINE string_t NormalizeNFC(const string_t &input, StringHeap &heap) {
	const auto view = input.AsView();
	if (text::Normalizer::IsNormalized(FORM, view)) {
		return input;
	}
	return WriteBoundedString(heap, view.size(), text::Normalizer::Utf8Bound(FORM, view.size()),
	                          [&](char *output) { return text::Normalizer::Normalize(FORM, view, output); });
}

struct NFCNormalizeOperator {
	template <typename INPUT_TYPE, typename RESULT_TYPE>
	static RESULT_TYPE Operation(const INPUT_TYPE &input, StringHeap &heap) {
		const auto &leads = text::UNSAFE_LEAD_CLASSES[static_cast<size_t>(FORM)];
		if (input.IsInlined() && !irs::analysis::classify::HasLead(input, leads)) {
			return input;
		}
		return NormalizeNFC(input, heap);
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
