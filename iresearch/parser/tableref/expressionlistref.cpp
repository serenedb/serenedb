#include "iresearch/parser/tableref/expressionlistref.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

std::string ExpressionListRef::ToString() const {
	return BaseToString(ValuesToString(), expected_names);
}

std::string ExpressionListRef::ValuesToString() const {
	D_ASSERT(!values.empty());
	const auto row_formatter = [](std::string *out, const std::vector<std::unique_ptr<ParsedExpression>> &row) {
		absl::StrAppend(out, "(", absl::StrJoin(row, ", ", ToStringFormatter()), ")");
	};
	return absl::StrCat("(VALUES ", absl::StrJoin(values, ", ", row_formatter), ")");
}

bool ExpressionListRef::Equals(const TableRef &other_p) const {
	if (!TableRef::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<ExpressionListRef>();
	if (values.size() != other.values.size()) {
		return false;
	}
	for (idx_t i = 0; i < values.size(); i++) {
		if (values[i].size() != other.values[i].size()) {
			return false;
		}
		for (idx_t j = 0; j < values[i].size(); j++) {
			if (!values[i][j]->Equals(*other.values[i][j])) {
				return false;
			}
		}
	}
	return true;
}

std::unique_ptr<TableRef> ExpressionListRef::Copy() {
	// value list
	auto result = std::make_unique<ExpressionListRef>();
	for (auto &val_list : values) {
		std::vector<std::unique_ptr<ParsedExpression>> new_val_list;
		new_val_list.reserve(val_list.size());
		for (auto &val : val_list) {
			new_val_list.push_back(val->Copy());
		}
		result->values.push_back(std::move(new_val_list));
	}
	result->expected_names = expected_names;
	result->expected_types = expected_types;
	CopyProperties(*result);
	return std::move(result);
}

} // namespace duckdb
