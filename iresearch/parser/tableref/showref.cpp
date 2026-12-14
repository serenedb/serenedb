#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/parser/keyword_helper.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

ShowRef::ShowRef() : TableRef(TableReferenceType::SHOW_REF), show_type(ShowType::DESCRIBE) {
}

std::string ShowRef::ToString() const {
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
	const bool show_from = show_type == ShowType::SHOW_FROM;
	const bool has_catalog = show_from && !GetCatalogName().empty();
	// The special-form names are stored pre-quoted (e.g. "\"databases\"") so the binder can recognize them;
	// emit them as-is so re-parsing yields the special form again
	const bool special = !query && show_type == ShowType::SHOW_SPECIAL;
	const bool special_name = special && GetTableName() != "__show_tables_expanded";
	const bool named = !query && !special && !GetTableName().empty();
	return absl::StrCat(show_type == ShowType::SUMMARY ? "SUMMARIZE "
	                    : show_from                    ? "SHOW TABLES FROM "
	                                                   : "DESCRIBE ",
	                    has_catalog ? SQLIdentifier::ToString(GetCatalogName()) : std::string(),
	                    has_catalog && !GetSchemaName().empty() ? "." : "",
	                    show_from ? SQLIdentifier::ToString(GetSchemaName()) : std::string(), query ? "(" : "",
	                    query ? query->ToString() : std::string(), query ? ")" : "",
	                    special_name ? GetTableName().GetIdentifierName() : std::string_view {},
	                    named ? qualified_name.ToString() : std::string());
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

std::unique_ptr<TableRef> ShowRef::Copy() {
	auto copy = std::make_unique<ShowRef>();

	copy->qualified_name = qualified_name;
	copy->query = query ? query->Copy() : nullptr;
	copy->show_type = show_type;
	CopyProperties(*copy);

	return std::move(copy);
}

} // namespace duckdb
