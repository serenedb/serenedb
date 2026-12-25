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

std::unique_ptr<CopyInfo> CopyInfo::Copy() const {
	auto result = std::make_unique<CopyInfo>();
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

std::string CopyInfo::CopyOptionsToString() const {
	// We only output the format if there is a format, and it was manually set.
	const bool output_format = !format.empty() && !is_format_auto_detected;
	if (!output_format && options.empty() && parsed_options.empty()) {
		return {};
	}
	auto parsed = absl::StrJoin(parsed_options, ", ", [](std::string *out, const auto &opt) {
		auto &expr = opt.second;
		absl::StrAppend(out, SQLQuotedIdentifier::ToString(opt.first), expr ? " " : "",
		                expr ? expr->ToString() : std::string());
	});
	auto bound = absl::StrJoin(options, ", ", [](std::string *out, const auto &opt) {
		auto &values = opt.second;
		const bool list = values.size() > 1;
		auto sql_values = absl::StrJoin(values, ", ", [](std::string *out, const Value &value) {
			absl::StrAppend(out, value.ToSQLString());
		});
		absl::StrAppend(out, SQLQuotedIdentifier::ToString(opt.first), " ", list ? "( " : "", sql_values,
		                list ? " )" : "");
	});
	return absl::StrCat(" (", output_format ? " FORMAT " : "", output_format ? SQLString::ToString(format) : std::string(),
	                    output_format && !parsed_options.empty() ? ", " : "", parsed,
	                    (output_format || !parsed_options.empty()) && !options.empty() ? ", " : "", bound, " )");
}

std::string CopyInfo::TablePartToString() const {
	D_ASSERT(!GetQualifiedName().Name().empty());
	auto result = qualified_name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);

	// (c1, c2, ..)
	if (!select_list.empty()) {
		absl::StrAppend(&result, " (", absl::StrJoin(select_list, ", ", SQLIdentifierFormatter()), " )");
	}
	return result;
}

std::string CopyInfo::ToString() const {
	D_ASSERT(!is_from || !select_statement);
	// COPY (select-node) TO ...
	const bool from_select = !is_from && select_statement;
	const bool path_expression = file_path_expression && file_path.empty();
	return absl::StrCat("COPY ", from_select ? "(" : "",
	                    from_select ? select_statement->ToString() : TablePartToString(), from_select ? ")" : "",
	                    is_from ? " FROM" : " TO ", path_expression ? "(" : " ",
	                    path_expression ? file_path_expression->ToString() : SQLString::ToString(file_path),
	                    path_expression ? ")" : "", CopyOptionsToString(), where_clause ? " WHERE " : "",
	                    where_clause ? where_clause->ToString() : std::string(), ";");
}

} // namespace duckdb
