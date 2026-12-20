#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/icu/text/text_normalizer.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {

idx_t DecodeCodepoint(const char *input, idx_t size, int32_t &codepoint) {
	D_ASSERT(size > 0);
	uint32_t decoded;
	const auto bytes = irs::utf8_utils::DecodeWellFormed(input, size, decoded);
	if (bytes == 0) {
		throw InternalException("Invalid UTF-8 encountered in DecodeCodepoint");
	}
	codepoint = static_cast<int32_t>(decoded);
	return bytes;
}

namespace {

void StripAccentsFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);
	std::string buffer;
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t input) {
		const auto view = input.AsView();
		if (irs::utf8_utils::IsAscii(view.data(), view.size())) {
			return input;
		}
		buffer.resize_and_overwrite(text::Normalizer::StripMarksBound(view.size()), [&](char *data, size_t) {
			return text::Normalizer::StripMarks(view, data);
		});
		if (buffer == view) {
			return input;
		}
		return StringVector::AddString(result, buffer);
	});
	StringVector::AddHeapReference(result, args.data[0]);
}

} // namespace

ScalarFunction StripAccentsFun::GetFunction() {
	ScalarFunction fun("strip_accents", {}, LogicalType::VARCHAR, StripAccentsFunction);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

} // namespace duckdb
