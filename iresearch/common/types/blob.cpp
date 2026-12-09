#include "iresearch/common/types/blob.hpp"
#include "iresearch/function/cast/default_casts.hpp"

#include "iresearch/common/assert.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/text_parse.hpp"
#include "iresearch/common/types/string_type.hpp"

#include "simdutf.h"

namespace duckdb {

constexpr const char *Blob::HEX_TABLE;
const int Blob::HEX_MAP[256] = {
    -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
    -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 0,  1,  2,  3,  4,  5,  6,  7,  8,  9,
    -1, -1, -1, -1, -1, -1, -1, 10, 11, 12, 13, 14, 15, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
    -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 10, 11, 12, 13, 14, 15, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
    -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
    -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
    -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
    -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
    -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};

bool IsRegularCharacter(data_t c) {
	return c >= 32 && c <= 126 && c != '\\' && c != '\'' && c != '"';
}

idx_t Blob::GetStringSize(string_t blob) {
	auto data = const_data_ptr_cast(blob.GetData());
	auto len = blob.GetSize();
	idx_t str_len = 0;
	for (idx_t i = 0; i < len; i++) {
		if (IsRegularCharacter(data[i])) {
			// ascii characters are rendered as-is
			str_len++;
		} else {
			// non-ascii characters are rendered as hexadecimal (e.g. \x00)
			str_len += 4;
		}
	}
	return str_len;
}

void Blob::ToString(string_t blob, char *output) {
	auto data = const_data_ptr_cast(blob.GetData());
	auto len = blob.GetSize();
	idx_t str_idx = 0;
	for (idx_t i = 0; i < len; i++) {
		if (IsRegularCharacter(data[i])) {
			// ascii characters are rendered as-is
			output[str_idx++] = UnsafeNumericCast<char>(data[i]);
		} else {
			auto byte_a = data[i] >> 4;
			auto byte_b = data[i] & 0x0F;
			D_ASSERT(byte_a >= 0 && byte_a < 16);
			D_ASSERT(byte_b >= 0 && byte_b < 16);
			// non-ascii characters are rendered as hexadecimal (e.g. \x00)
			output[str_idx++] = '\\';
			output[str_idx++] = 'x';
			output[str_idx++] = Blob::HEX_TABLE[byte_a];
			output[str_idx++] = Blob::HEX_TABLE[byte_b];
		}
	}
	D_ASSERT(str_idx == GetStringSize(blob));
}

string Blob::ToString(string_t blob) {
	auto str_len = GetStringSize(blob);
	auto buffer = make_unsafe_uniq_array_uninitialized<char>(str_len);
	Blob::ToString(blob, buffer.get());
	return string(buffer.get(), str_len);
}

static string BlobTextError(string_t str, const TextParsed &parsed) {
	switch (parsed.failure) {
	case TextFailure::UNTERMINATED:
		return StringUtil::Format("Invalid hex escape code encountered in string -> blob conversion of "
		                          "string \"%s\": unterminated escape code at end of blob",
		                          str.GetString());
	case TextFailure::ESCAPE:
		return StringUtil::Format(
		    "Invalid hex escape code encountered in string -> blob conversion of string \"%s\": %s", str.GetString(),
		    string(str.GetData() + parsed.position, 4));
	default:
		return StringUtil::Format(
		    "Invalid byte encountered in STRING -> BLOB conversion of string \"%s\". All non-ascii characters "
		    "must be escaped with hex codes (e.g. \\xAA)",
		    str.GetString());
	}
}

bool Blob::TryGetBlobSize(string_t str, idx_t &str_len, CastParameters &parameters) {
	str_len = 0;
	const auto parsed = TextParse::BlobSize<TextForm::DuckDB>(str.GetData(), str.GetSize(), str_len);
	if (parsed.Ok()) {
		return true;
	}
	HandleCastError::AssignError(BlobTextError(str, parsed), parameters);
	return false;
}

idx_t Blob::GetBlobSize(string_t str) {
	CastParameters parameters;
	return GetBlobSize(str, parameters);
}

idx_t Blob::GetBlobSize(string_t str, CastParameters &parameters) {
	idx_t str_len;
	auto result = Blob::TryGetBlobSize(str, str_len, parameters);
	if (!result) {
		throw InternalException("Blob::TryGetBlobSize failed but no exception was thrown!?");
	}
	return str_len;
}

void Blob::ToBlob(string_t str, data_ptr_t output) {
	idx_t written = 0;
	const auto parsed = TextParse::Blob<TextForm::DuckDB>(str.GetData(), str.GetSize(), char_ptr_cast(output), written);
	if (!parsed.Ok()) {
		throw ConversionException(BlobTextError(str, parsed));
	}
}

bool Blob::TryToBlob(string_t str, data_ptr_t output, idx_t &size, CastParameters &parameters) {
	size = 0;
	const auto parsed = TextParse::Blob<TextForm::DuckDB>(str.GetData(), str.GetSize(), char_ptr_cast(output), size);
	if (parsed.Ok()) {
		return true;
	}
	HandleCastError::AssignError(BlobTextError(str, parsed), parameters);
	return false;
}

string Blob::ToBlob(string_t str) {
	CastParameters parameters;
	return Blob::ToBlob(str, parameters);
}

string Blob::ToBlob(string_t str, CastParameters &parameters) {
	auto blob_len = GetBlobSize(str, parameters);
	auto buffer = make_unsafe_uniq_array_uninitialized<char>(blob_len);
	Blob::ToBlob(str, data_ptr_cast(buffer.get()));
	return string(buffer.get(), blob_len);
}

string Blob::ToBase64(string_t blob) {
	string result;
	result.resize_and_overwrite(Blob::ToBase64Size(blob), [&](char *data, size_t size) {
		Blob::ToBase64(blob, data);
		return size;
	});
	return result;
}

idx_t Blob::ToBase64Size(string_t blob) {
	// every 4 characters in base64 encode 3 bytes, plus (potential) padding at the end
	auto input_size = blob.GetSize();
	return ((input_size + 2) / 3) * 4;
}

void Blob::ToBase64(string_t blob, char *output) {
	simdutf::binary_to_base64(blob.GetData(), blob.GetSize(), output, simdutf::base64_default);
}

static bool TryFromBase64(string_t str, char *output, size_t &output_size) {
	const auto capacity = output_size;
	auto result = simdutf::base64_to_binary_safe(str.GetData(), str.GetSize(), output, output_size,
	                                             simdutf::base64_default, simdutf::last_chunk_handling_options::strict);
	if (result.error == simdutf::error_code::BASE64_EXTRA_BITS) {
		output_size = capacity;
		result = simdutf::base64_to_binary_safe(str.GetData(), str.GetSize(), output, output_size,
		                                        simdutf::base64_default, simdutf::last_chunk_handling_options::loose);
	}
	return result.error == simdutf::error_code::SUCCESS;
}

string Blob::FromBase64(string_t blob) {
	string result;
	bool success = false;
	result.resize_and_overwrite(FromBase64Size(blob), [&](char *data, size_t size) {
		success = TryFromBase64(blob, data, size);
		return success ? size : 0;
	});
	if (!success) {
		throw ConversionException("Could not decode string \"%s\" as base64", blob.GetString());
	}
	return result;
}

idx_t Blob::FromBase64Size(string_t str) {
	return simdutf::maximal_binary_length_from_base64(str.GetData(), str.GetSize());
}

idx_t Blob::FromBase64(string_t str, data_ptr_t output, idx_t output_size) {
	size_t decoded_size = output_size;
	if (!TryFromBase64(str, char_ptr_cast(output), decoded_size)) {
		throw ConversionException("Could not decode string \"%s\" as base64", str.GetString());
	}
	return decoded_size;
}

} // namespace duckdb
