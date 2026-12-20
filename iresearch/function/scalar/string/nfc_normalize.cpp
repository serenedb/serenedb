#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/icu/text/text_normalizer.hpp"

namespace duckdb {

namespace {

void NFCNormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);
	constexpr auto FORM = text::NormalizationForm::NFC;
	std::string buffer;
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t input) {
		const auto view = input.AsView();
		if (text::Normalizer::IsNormalized(FORM, view)) {
			return input;
		}
		buffer.resize_and_overwrite(text::Normalizer::Utf8Bound(FORM, view.size()), [&](char *data, size_t) {
			return text::Normalizer::Normalize(FORM, view, data);
		});
		return StringVector::AddString(result, buffer);
	});
	StringVector::AddHeapReference(result, args.data[0]);
}

} // namespace

ScalarFunction NFCNormalizeFun::GetFunction() {
	ScalarFunction fun("nfc_normalize", {}, LogicalType::VARCHAR, NFCNormalizeFunction);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

} // namespace duckdb
