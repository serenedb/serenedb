#pragma once

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <string>
#include <string_view>

#include "iresearch/database_connector/pool/pool_exception.hpp"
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
			throw duckdb::InvalidInputException("Invalid acquire mode '%s': expected 'force', 'wait' or 'try'",
			                                    mode_str);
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
			throw PoolException(absl::StrCat("Invalid unsupported acquire mode: d", static_cast<int>(mode)));
		}
	}
};

} // namespace pool
} // namespace dbconnector
