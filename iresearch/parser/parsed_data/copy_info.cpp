#include "iresearch/parser/parsed_data/copy_info.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/query_node.hpp"

namespace duckdb {

CopyInfo::CopyInfo()
    : ParseInfo(TYPE), is_from(false), is_format_auto_detected(true),
      qualified_name({Identifier::DefaultSchema()}, Identifier()) {
}

unique_ptr<CopyInfo> CopyInfo::Copy() const {
	auto result = make_uniq<CopyInfo>();
	result->qualified_name = qualified_name;
	result->select_list = select_list;
	result->file_path_expression = file_path_expression ? file_path_expression->Copy() : nullptr;
	result->file_path = file_path;
	result->is_from = is_from;
	result->format = format;
	result->is_format_auto_detected = is_format_auto_detected;
	for (auto &entry : parsed_options) {
		result->parsed_options[entry.first] = entry.second ? entry.second->Copy() : nullptr;
	}
	result->options = options;
	if (select_statement) {
		result->select_statement = select_statement->Copy();
	}
	result->where_clause = where_clause ? where_clause->Copy() : nullptr;
	return result;
}

bool CopyInfo::Equals(const CopyInfo &other) const {
	if (qualified_name != other.qualified_name || select_list != other.select_list || is_from != other.is_from ||
	    format != other.format || is_format_auto_detected != other.is_format_auto_detected ||
	    file_path != other.file_path || options.size() != other.options.size() ||
	    parsed_options.size() != other.parsed_options.size()) {
		return false;
	}
	if (!ParsedExpression::Equals(file_path_expression, other.file_path_expression)) {
		return false;
	}
	for (auto &entry : options) {
		auto other_entry = other.options.find(entry.first);
		if (other_entry == other.options.end() || entry.second != other_entry->second) {
			return false;
		}
	}
	for (auto &entry : parsed_options) {
		auto other_entry = other.parsed_options.find(entry.first);
		if (other_entry == other.parsed_options.end() || !ParsedExpression::Equals(entry.second, other_entry->second)) {
			return false;
		}
	}
	if (select_statement && other.select_statement) {
		return select_statement->Equals(other.select_statement.get());
	}
	return !select_statement && !other.select_statement;
}

string CopyInfo::CopyOptionsToString() const {
	// We only output the format if there is a format, and it was manually set.
	const bool output_format = !format.empty() && !is_format_auto_detected;
	if (!output_format && options.empty() && parsed_options.empty()) {
		return string();
	}
	string result = " (";
	std::string_view separator;
	if (output_format) {
		absl::StrAppend(&result, " FORMAT ", SQLString::ToString(format));
		separator = ", ";
	}
	for (auto &opt : parsed_options) {
		auto &name = opt.first;
		auto &expr = opt.second;
		absl::StrAppend(&result, separator, SQLQuotedIdentifier::ToString(name));
		if (expr) {
			absl::StrAppend(&result, " ", expr->ToString());
		}
		separator = ", ";
	}
	for (auto &opt : options) {
		auto &name = opt.first;
		auto &values = opt.second;

		absl::StrAppend(&result, separator, SQLQuotedIdentifier::ToString(name), " ");
		separator = ", ";
		// Options like HEADER don't need an explicit value
		// just providing the name already sets it to true
		if (values.size() == 1) {
			absl::StrAppend(&result, values[0].ToSQLString());
		} else if (values.size() > 1) {
			auto list = absl::StrJoin(values, ", ", [](string *out, const Value &value) {
				absl::StrAppend(out, value.ToSQLString());
			});
			absl::StrAppend(&result, "( ", list, " )");
		}
	}
	result += " )";
	return result;
}

string CopyInfo::TablePartToString() const {
	D_ASSERT(!GetQualifiedName().Name().empty());
	auto result = qualified_name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);

	// (c1, c2, ..)
	if (!select_list.empty()) {
		auto columns = absl::StrJoin(select_list, ", ", [](string *out, const Identifier &column) {
			absl::StrAppend(out, SQLIdentifier::ToString(column));
		});
		absl::StrAppend(&result, " (", columns, " )");
	}
	return result;
}

string CopyInfo::ToString() const {
	string result = "COPY ";
	if (is_from) {
		D_ASSERT(!select_statement);
		absl::StrAppend(&result, TablePartToString(), " FROM");
	} else {
		if (select_statement) {
			// COPY (select-node) TO ...
			absl::StrAppend(&result, "(", select_statement->ToString(), ")");
		} else {
			result += TablePartToString();
		}
		result += " TO ";
	}
	if (file_path_expression && file_path.empty()) {
		absl::StrAppend(&result, "(", file_path_expression->ToString(), ")");
	} else {
		absl::StrAppend(&result, " ", SQLString::ToString(file_path));
	}
	result += CopyOptionsToString();
	if (where_clause) {
		absl::StrAppend(&result, " WHERE ", where_clause->ToString());
	}
	result += ";";
	return result;
}

} // namespace duckdb
