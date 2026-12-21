#include "iresearch/parser/tableref/table_function_ref.hpp"
#include <vector>

namespace duckdb {

TableFunctionRef::TableFunctionRef() : TableRef(TableReferenceType::TABLE_FUNCTION) {
}

std::string TableFunctionRef::ToString() const {
	auto result = function->ToString();
	if (with_ordinality == OrdinalityType::WITH_ORDINALITY) {
		result += " WITH ORDINALITY";
	}
	return BaseToString(std::move(result), column_name_alias);
}

bool TableFunctionRef::Equals(const TableRef &other_p) const {
	if (!TableRef::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<TableFunctionRef>();
	return bind_info == other.bind_info && function->Equals(*other.function);
}

const std::unique_ptr<ParsedExpression> &TableFunctionRef::SerializableFunction() const {
	if (bind_info) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Cannot serialize a table function with process-local bind input"));
	}
	return function;
}

std::unique_ptr<TableRef> TableFunctionRef::Copy() {
	auto copy = std::make_unique<TableFunctionRef>();

	copy->function = function->Copy();
	copy->bind_info = bind_info;
	copy->column_name_alias = column_name_alias;
	copy->with_ordinality = with_ordinality;
	CopyProperties(*copy);

	return std::move(copy);
}

} // namespace duckdb
