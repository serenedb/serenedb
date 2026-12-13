#include "iresearch/formats/utf8_validation.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/vector/string_vector.hpp"

#include <simdutf.h>

namespace duckdb {

Utf8Validation ParseUtf8Validation(const string &value) {
	if (StringUtil::CIEquals(value, "strict")) {
		return Utf8Validation::STRICT_UTF8;
	}
	if (StringUtil::CIEquals(value, "replace")) {
		return Utf8Validation::REPLACE_UTF8;
	}
	if (StringUtil::CIEquals(value, "ignore")) {
		return Utf8Validation::IGNORE_UTF8;
	}
	throw BinderException("utf8_validation option \"%s\" not recognized, must be one of 'strict', 'replace', 'ignore'",
	                      value);
}

bool Utf8TextValid(const char *data, idx_t size) {
	idx_t non_ascii = size;
	for (idx_t at = 0; at < size; at += CSV_BLOCK_BYTES) {
		const idx_t available = MinValue<idx_t>(size - at, CSV_BLOCK_BYTES);
		const uint64_t valid = BlockMask(available);
		const auto block = LoadBlock(data + at, available);
		if (block.Equal('\0') & valid) {
			return false;
		}
		if (non_ascii == size && (block.NonAscii() & valid)) {
			non_ascii = at;
		}
	}
	return non_ascii == size || Utf8Proc::IsValid(data + non_ascii, size - non_ascii);
}

bool Utf8TextCopy(const char *data, idx_t size, char *out) {
	bool has_nul = false;
	bool non_ascii = false;
	idx_t at = 0;
	if (size >= CSV_BLOCK_BYTES) {
		CsvVector nul;
		CsvVector bytes;
		do {
			const CsvVector block(data + at);
			memcpy(out + at, data + at, CSV_BLOCK_BYTES);
			nul.MergeEqual(block, '\0');
			bytes.Merge(block);
			at += CSV_BLOCK_BYTES;
		} while (size - at >= CSV_BLOCK_BYTES);
		has_nul = nul.Any();
		non_ascii = bytes.HasNonAscii();
	}
	if (at != size) {
		const idx_t rest = size - at;
		const uint64_t valid = BlockMask(rest);
		const auto block = LoadBlock(data + at, rest);
		memcpy(out + at, data + at, rest);
		has_nul = has_nul || (block.Equal('\0') & valid) != 0;
		non_ascii = non_ascii || (block.NonAscii() & valid) != 0;
	}
	return !has_nul && (!non_ascii || simdutf::validate_utf8(out, size));
}

const ByteSet &NonAsciiBytes() {
	static const ByteSet bytes = [] {
		ByteSet set;
		set.AddRange(static_cast<char>(0x80), static_cast<char>(0xFF));
		return set;
	}();
	return bytes;
}

std::string_view Utf8Replacement(Utf8Validation mode) {
	return mode == Utf8Validation::REPLACE_UTF8 ? "?" : "";
}

void RepairUtf8(const char *data, idx_t size, std::string_view replacement, string &out) {
	out.reserve(out.size() + size);
	Utf8Proc::ForEachValidRun(
	    data, size, [&](const char *run, idx_t length) { out.append(run, length); },
	    [&]() { out.append(replacement.data(), replacement.size()); });
}

Utf8Checked RepairInvalidUtf8(Utf8Validation mode, Vector *result, const char *data, idx_t size, string_t &repaired) {
	if (mode == Utf8Validation::STRICT_UTF8) {
		return Utf8Checked::INVALID;
	}
	if (!result) {
		throw InternalException("Repairing invalid UTF-8 requires a target vector");
	}
	repaired = RepairUtf8(mode, *result, data, size);
	return Utf8Checked::REPAIRED;
}

string_t RepairUtf8(Utf8Validation mode, Vector &result, const char *data, idx_t size) {
	D_ASSERT(mode != Utf8Validation::STRICT_UTF8);
	const auto replacement = Utf8Replacement(mode);
	D_ASSERT(replacement.size() <= 1);
	auto target = StringVector::EmptyString(result, size);
	const auto begin = target.GetDataWriteable();
	auto out = begin;
	Utf8Proc::ForEachValidRun(
	    data, size,
	    [&](const char *run, idx_t run_length) {
		    memcpy(out, run, run_length);
		    out += run_length;
	    },
	    [&]() {
		    memcpy(out, replacement.data(), replacement.size());
		    out += replacement.size();
	    });
	return string_t(begin, UnsafeNumericCast<uint32_t>(out - begin));
}

} // namespace duckdb
