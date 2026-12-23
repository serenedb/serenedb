#include "iresearch/parser/tableref/basetableref.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"

namespace duckdb {

std::string BaseTableRef::ToString() const {
	return absl::StrCat(GetQualifiedName().ToString(), AliasToString(column_name_alias), at_clause ? " " : "",
	                    at_clause ? at_clause->ToString() : "", SampleToString());
}

bool BaseTableRef::Equals(const TableRef &other_p) const {
	if (!TableRef::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<BaseTableRef>();
	return other.GetQualifiedName() == GetQualifiedName() && column_name_alias == other.column_name_alias &&
	       AtClause::Equals(at_clause.get(), other.at_clause.get());
}

std::unique_ptr<TableRef> BaseTableRef::Copy() {
	auto copy = std::make_unique<BaseTableRef>();

	copy->SetQualifiedName(GetQualifiedName());
	copy->column_name_alias = column_name_alias;
	copy->at_clause = at_clause ? at_clause->Copy() : nullptr;
	copy->function_body = function_body;
	CopyProperties(*copy);

	return std::move(copy);
}

} // namespace duckdb
