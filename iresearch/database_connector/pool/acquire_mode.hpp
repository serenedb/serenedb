#pragma once

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <string>
#include <string_view>

#include "iresearch/common/exception.hpp"

namespace dbconnector {
namespace pool {

enum class AcquireMode { FORCE, WAIT, TRY };

struct AcquireModeHelpers {
	static AcquireMode FromString(std::string_view mode_str) {
		if (absl::EqualsIgnoreCase(mode_str, "force")) {
			return AcquireMode::FORCE;
		} else if (absl::EqualsIgnoreCase(mode_str, "wait")) {
			return AcquireMode::WAIT;
		} else if (absl::EqualsIgnoreCase(mode_str, "try")) {
			return AcquireMode::TRY;
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Invalid acquire mode '", mode_str, "': expected 'force', 'wait' or 'try'"));
		}
	}

	static std::string_view ToString(AcquireMode mode) {
		switch (mode) {
		case AcquireMode::FORCE:
			return "force";
		case AcquireMode::WAIT:
			return "wait";
		case AcquireMode::TRY:
			return "try";
		default:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Invalid unsupported acquire mode: ", static_cast<int>(mode)));
		}
	}
};

} // namespace pool
} // namespace dbconnector
