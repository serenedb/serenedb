#include "iresearch/main/valid_checker.hpp"
#include "iresearch/main/settings.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

ValidChecker::ValidChecker(DatabaseInstance &db) : db(db), is_invalidated(false) {
}

void ValidChecker::Failed(ExceptionType type, std::string_view error) {
	if (!Exception::InvalidatesDatabase(type) && type != ExceptionType::INTERNAL) {
		return;
	}
	absl::MutexLock l(invalidate_lock);
	invalidated_msg = error;
	is_invalidated = true;
}

bool ValidChecker::IsInvalidated() const {
	return is_invalidated && !Settings::Get<DisableDatabaseInvalidationSetting>(db);
}

void ValidChecker::Check() {
	if (!IsInvalidated()) {
		return;
	}
	static constexpr std::string_view REFUSED = "Failed: database has been invalidated because of a previous fatal "
	                                            "error. The database must be restarted prior to being used again.\n";
	absl::MutexLock l(invalidate_lock);
	if (absl::StrContains(invalidated_msg, REFUSED)) {
		throw FatalException(invalidated_msg);
	}
	throw FatalException(absl::StrCat(REFUSED, "Original error: \"", invalidated_msg, "\""));
}

} // namespace duckdb
