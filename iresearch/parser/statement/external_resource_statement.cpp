#include "iresearch/parser/statement/external_resource_statement.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

ExternalResourceStatement::ExternalResourceStatement(ExternalResourceOperation operation)
    : SQLStatement(StatementType::EXTERNAL_RESOURCE_STATEMENT), operation(operation) {
}

ExternalResourceStatement::ExternalResourceStatement(const ExternalResourceStatement &other)
    : SQLStatement(other), operation(other.operation), type(other.type), name(other.name), all(other.all) {
	if (other.handle) {
		handle = other.handle->Copy();
	}
	for (auto &entry : other.options) {
		options[entry.first] = entry.second->Copy();
	}
}

unique_ptr<SQLStatement> ExternalResourceStatement::Copy() const {
	return unique_ptr<ExternalResourceStatement>(new ExternalResourceStatement(*this));
}

string ExternalResourceStatement::ToString() const {
	const bool has_name = !name.empty();
	switch (operation) {
	case ExternalResourceOperation::CREATE: {
		const bool has_options = !options.empty();
		return absl::StrCat("CREATE EXTERNAL RESOURCE ", SQLString::ToString(type), has_name ? " AS " : "",
		                    has_name ? SQLIdentifier::ToString(name) : "", has_options ? " (" : "",
		                    absl::StrJoin(options, ", ",
		                                  [](std::string *out, const auto &opt) {
			                                  absl::StrAppend(out, SQLIdentifier::ToString(opt.first), " ",
			                                                  opt.second->ToString());
		                                  }),
		                    has_options ? ")" : "");
	}
	case ExternalResourceOperation::REGISTER:
		return absl::StrCat("REGISTER EXTERNAL RESOURCE ", SQLString::ToString(type), has_name ? " AS " : "",
		                    has_name ? SQLIdentifier::ToString(name) : "", " FROM ",
		                    handle ? handle->ToString() : "");
	case ExternalResourceOperation::DESTROY:
		return absl::StrCat("DESTROY EXTERNAL RESOURCE ", SQLIdentifier::ToString(name));
	case ExternalResourceOperation::SHOW:
		return all ? "SHOW ALL EXTERNAL RESOURCES" : "SHOW EXTERNAL RESOURCES";
	}
	return {};
}

} // namespace duckdb
