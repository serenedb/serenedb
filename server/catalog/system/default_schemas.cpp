#include "iresearch/catalog/default/default_schemas.hpp"

namespace duckdb {

struct DefaultSchema {
	const char *name;
};

static const DefaultSchema internal_schemas[] = {{"information_schema"}, {"pg_catalog"}, {nullptr}};

bool DefaultSchemaGenerator::IsDefaultSchema(const Identifier &input_schema) {
	for (idx_t index = 0; internal_schemas[index].name != nullptr; index++) {
		if (internal_schemas[index].name == input_schema) {
			return true;
		}
	}
	return false;
}

} // namespace duckdb
