#include "iresearch/common/identifier.hpp"

#include "iresearch/common/types/uuid.hpp"

namespace duckdb {

Identifier GenerateInternalName(const char *prefix) {
	return Identifier(absl::StrCat(prefix, UUID::ToString(UUID::GenerateRandomUUID())));
}

} // namespace duckdb
