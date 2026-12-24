#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/constraints/list.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

#include <magic_enum/magic_enum.hpp>

namespace duckdb {
namespace {

void CollectColumnNames(const ParsedExpression &expr, case_insensitive_set_t &names) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		names.insert(expr.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { CollectColumnNames(child, names); });
}

struct InlineConstraints {
	bool has_named_not_null = false;
	std::string not_null;
	std::string primary_key;
	std::string unique;
};

std::string ColumnsToString(const CreateTableInfo &info) {
	const auto name_of = [&](const Constraint &constraint) {
		return constraint.constraint_name == info.DefaultConstraintName(constraint) ? std::string()
		                                                                            : constraint.NameToString();
	};
	logical_index_map_t<InlineConstraints> inline_constraints;
	identifier_set_t primary_key;
	std::string table_constraints;
	for (auto &constraint : info.constraints) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			auto &column = inline_constraints[constraint->Cast<NotNullConstraint>().index];
			const auto name = name_of(*constraint);
			column.has_named_not_null = !name.empty();
			column.not_null = absl::StrCat(" ", name, constraint->ToString());
			continue;
		}
		if (constraint->type == ConstraintType::UNIQUE) {
			auto &key = constraint->Cast<UniqueConstraint>();
			if (key.HasIndex()) {
				auto &column = inline_constraints[key.GetIndex()];
				const bool has_mode = key.check_mode != ConstraintCheckMode::DEFAULT;
				absl::StrAppend(key.IsPrimaryKey() ? &column.primary_key : &column.unique, " ", name_of(key),
				                key.IsPrimaryKey() ? "PRIMARY KEY" : "UNIQUE", has_mode ? " " : "",
				                has_mode ? magic_enum::enum_name(key.check_mode) : std::string_view());
				continue;
			}
			if (key.IsPrimaryKey()) {
				primary_key.insert(key.GetColumnNames().begin(), key.GetColumnNames().end());
			}
		}
		if (constraint->type == ConstraintType::FOREIGN_KEY &&
		    !constraint->Cast<ForeignKeyConstraint>().info.IsAppendConstraint()) {
			continue;
		}
		absl::StrAppend(&table_constraints, ", ", name_of(*constraint), constraint->ToString());
	}

	std::string result = "(";
	for (auto &column : info.columns.Logical()) {
		absl::StrAppend(&result, column.Oid() > 0 ? ", " : "", column.ToSQLString());
		const auto entry = inline_constraints.find(column.Logical());
		if (entry == inline_constraints.end()) {
			continue;
		}
		const auto &constraints = entry->second;
		const bool in_primary_key = !constraints.primary_key.empty() || primary_key.contains(column.Name());
		absl::StrAppend(&result,
		                in_primary_key && !constraints.has_named_not_null ? std::string_view() : constraints.not_null,
		                constraints.primary_key, constraints.unique);
	}
	absl::StrAppend(&result, table_constraints, ")");
	return result;
}

} // namespace

CreateTableInfo::CreateTableInfo() : CreateInfo(CatalogType::TABLE_ENTRY, Identifier::InvalidSchema()) {
}

CreateTableInfo::CreateTableInfo(QualifiedName qualified_name_p) : CreateInfo(CatalogType::TABLE_ENTRY) {
	SetQualifiedName(std::move(qualified_name_p));
}

CreateTableInfo::CreateTableInfo(SchemaCatalogEntry &schema, const Identifier &name_p)
    : CreateTableInfo(schema.GetQualifiedName(name_p)) {
}

std::unique_ptr<CreateInfo> CreateTableInfo::Copy() const {
	auto result = std::make_unique<CreateTableInfo>(GetQualifiedName());
	CopyProperties(*result);
	result->columns = columns.Copy();
	for (auto &constraint : constraints) {
		result->constraints.push_back(constraint->Copy());
	}
	for (auto &partition : partition_keys) {
		result->partition_keys.push_back(partition->Copy());
	}
	for (auto &order : sort_keys) {
		result->sort_keys.emplace_back(order.type, order.null_order, order.expression->Copy());
	}
	result->serial_columns = serial_columns;
	result->row_type_oid = row_type_oid;
	for (auto &option : options) {
		result->options.emplace(option.first, option.second->Copy());
	}
	if (query) {
		result->query = irs::utils::downCast<SelectStatement>(query->Copy());
	}
	return std::move(result);
}

std::string CreateTableInfo::ExtraOptionsToString() const {
	auto options_sql = absl::StrJoin(options, ",", [](std::string *out, const auto &entry) {
		absl::StrAppend(out, "'", entry.first, "'=", entry.second->ToString());
	});
	const bool partitioned = !partition_keys.empty();
	const bool sorted = !sort_keys.empty();
	const bool with_options = !options.empty();
	return absl::StrCat(partitioned ? " PARTITIONED BY (" : "", absl::StrJoin(partition_keys, ",", ToStringFormatter()),
	                    partitioned ? ")" : "", sorted ? " SORTED BY (" : "",
	                    absl::StrJoin(sort_keys, ", ", ToStringFormatter()), sorted ? ")" : "",
	                    with_options ? " WITH (" : "", options_sql, with_options ? ")" : "");
}

std::string CreateTableInfo::DefaultConstraintName(const Constraint &constraint) const {
	auto &table = GetTableName().GetIdentifierName();
	switch (constraint.type) {
	case ConstraintType::UNIQUE: {
		auto &unique = constraint.Cast<UniqueConstraint>();
		if (unique.IsPrimaryKey()) {
			return absl::StrCat(table, "_pkey");
		}
		if (unique.HasIndex()) {
			return absl::StrCat(table, "_", columns.GetColumn(unique.GetIndex()).Name().GetIdentifierName(), "_key");
		}
		return absl::StrCat(table, "_", absl::StrJoin(unique.GetColumnNames(), "_", IdentifierNameFormatter()), "_key");
	}
	case ConstraintType::CHECK: {
		case_insensitive_set_t names;
		CollectColumnNames(*constraint.Cast<CheckConstraint>().expression, names);
		return names.size() == 1 ? absl::StrCat(table, "_", *names.begin(), "_check") : absl::StrCat(table, "_check");
	}
	case ConstraintType::FOREIGN_KEY:
		return absl::StrCat(
		    table, "_",
		    absl::StrJoin(constraint.Cast<ForeignKeyConstraint>().fk_columns, "_", IdentifierNameFormatter()), "_fkey");
	case ConstraintType::NOT_NULL:
		return absl::StrCat(
		    table, "_", columns.GetColumn(constraint.Cast<NotNullConstraint>().index).Name().GetIdentifierName(),
		    "_not_null");
	default:
		throw InternalException("Unrecognized constraint type in DefaultConstraintName");
	}
}

std::string CreateTableInfo::ToString() const {
	if (query) {
		return absl::StrCat(GetCreatePrefix("TABLE"), QualifiedNameToString(),
		                    TableCatalogEntry::ColumnNamesToSQL(columns), ExtraOptionsToString(), " AS ",
		                    query->ToString());
	}
	return absl::StrCat(GetCreatePrefix("TABLE"), QualifiedNameToString(), ColumnsToString(*this),
	                    ExtraOptionsToString(), ";");
}

} // namespace duckdb
