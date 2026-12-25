#include "iresearch/common/enums/statement_type.hpp"

#include <absl/strings/strip.h>
#include <magic_enum/magic_enum.hpp>

#include "catalog/transaction.h"

namespace duckdb {

std::string_view StatementTypeToString(StatementType type) {
	return absl::StripSuffix(magic_enum::enum_name(type), "_STATEMENT");
}

void StatementProperties::Writes(sdb::catalog::Oid server) {
	if (writes && *writes != server) {
		sdb::catalog::ThrowWritesTwoPlaces();
	}
	writes = server;
}

} // namespace duckdb
