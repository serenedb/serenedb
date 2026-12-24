#include "iresearch/main/error_manager.hpp"
#include "iresearch/utils/utf8_utils.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

InvalidInputException ErrorManager::InvalidUnicodeError(std::string_view input, std::string_view context) {
	irs::utf8_utils::UnicodeInvalidReason reason;
	size_t pos;
	auto unicode = irs::utf8_utils::Analyze(input.data(), input.size(), &reason, &pos);
	if (unicode != irs::utf8_utils::UnicodeType::Invalid) {
		return InvalidInputException(
		    absl::StrCat("Invalid unicode error thrown but no invalid unicode detected in ", context));
	}
	const auto base_message = [&]() -> std::string_view {
		switch (reason) {
		case irs::utf8_utils::UnicodeInvalidReason::ByteMismatch:
			return "Invalid unicode (byte sequence mismatch)";
		case irs::utf8_utils::UnicodeInvalidReason::InvalidUnicode:
			return "Invalid unicode";
		default:
			return {};
		}
	}();
	return InvalidInputException(absl::StrCat(base_message, " detected in ", context));
}

} // namespace duckdb
