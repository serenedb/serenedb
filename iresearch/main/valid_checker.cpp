#include "iresearch/main/valid_checker.hpp"

namespace duckdb {

void ValidChecker::Invalidate(std::string error) {
	absl::MutexLock l(invalidate_lock);
	is_invalidated = true;
	invalidated_msg = std::move(error);
}

bool ValidChecker::IsInvalidated() {
	return is_invalidated;
}

std::string ValidChecker::InvalidatedMessage() {
	absl::MutexLock l(invalidate_lock);
	return invalidated_msg;
}

} // namespace duckdb
