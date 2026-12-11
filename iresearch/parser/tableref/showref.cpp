#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/parser/keyword_helper.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

ShowRef::ShowRef() : TableRef(TableReferenceType::SHOW_REF), show_type(ShowType::DESCRIBE) {
}

string ShowRef::ToString() const {
	if (show_type == ShowType::SHOW) {
		if (!GetTableName().empty()) {
			// "SHOW name" / "SHOW schema.table" keeps a describe fallback query, but its canonical form is the name
			return absl::StrCat("SHOW ", qualified_name.ToString());
		}
		if (query) {
			// "SHOW (SELECT ...)"
			return absl::StrCat("SHOW (", query->ToString(), ")");
		}
		return "SHOW ";
	}
	string result;
	if (show_type == ShowType::SUMMARY) {
		result = "SUMMARIZE ";
	} else if (show_type == ShowType::SHOW_FROM) {
		const bool has_catalog = !GetCatalogName().empty();
		result = absl::StrCat("SHOW TABLES FROM ", has_catalog ? SQLIdentifier::ToString(GetCatalogName()) : string(),
		                      has_catalog && !GetSchemaName().empty() ? "." : "",
		                      SQLIdentifier::ToString(GetSchemaName()));
	} else {
		result = "DESCRIBE ";
	}
	if (query) {
		absl::StrAppend(&result, "(", query->ToString(), ")");
	} else if (show_type == ShowType::SHOW_SPECIAL) {
		// The special-form names are stored pre-quoted (e.g. "\"databases\"") so the binder can recognize them;
		// emit them as-is so re-parsing yields the special form again
		if (GetTableName() != "__show_tables_expanded") {
			result += GetTableName().GetIdentifierName();
		}
	} else if (!GetTableName().empty()) {
		result += qualified_name.ToString();
	}
	return result;
}

bool ShowRef::Equals(const TableRef &other_p) const {
	if (!TableRef::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<ShowRef>();
	if (other.query.get() != query.get()) {
		if (!query || !query->Equals(other.query.get())) {
			return false;
		}
	}
	return qualified_name == other.qualified_name && show_type == other.show_type;
}

unique_ptr<TableRef> ShowRef::Copy() {
	auto copy = make_uniq<ShowRef>();

	copy->qualified_name = qualified_name;
	copy->query = query ? query->Copy() : nullptr;
	copy->show_type = show_type;
	CopyProperties(*copy);

	return std::move(copy);
}

} // namespace duckdb
