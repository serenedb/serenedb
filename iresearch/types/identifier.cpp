#include "iresearch/types/identifier.hpp"

#include "iresearch/types/uuid.hpp"

namespace duckdb {

Identifier GenerateInternalName(const char *prefix) {
	return Identifier(absl::StrCat(prefix, UUID::ToString(UUID::GenerateRandomUUID())));
}

} // namespace duckdb
