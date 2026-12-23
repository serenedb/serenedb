#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/exception/catalog_exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/constraints/check_constraint.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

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

static void CollectColumnNames(const ParsedExpression &expr, case_insensitive_set_t &names) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		names.insert(expr.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { CollectColumnNames(child, names); });
}

static std::string DefaultConstraintName(const CreateTableInfo &base, const Constraint &constraint) {
	auto &table = base.GetTableName().GetIdentifierName();
	switch (constraint.type) {
	case ConstraintType::UNIQUE: {
		auto &unique = constraint.Cast<UniqueConstraint>();
		if (unique.IsPrimaryKey()) {
			return absl::StrCat(table, "_pkey");
		}
		if (unique.HasIndex()) {
			return absl::StrCat(table, "_", base.columns.GetColumn(unique.GetIndex()).Name().GetIdentifierName(),
			                    "_key");
		}
		return absl::StrCat(table, "_", absl::StrJoin(unique.GetColumnNames(), "_", IdentifierNameFormatter()), "_key");
	}
	case ConstraintType::CHECK: {
		case_insensitive_set_t columns;
		CollectColumnNames(*constraint.Cast<CheckConstraint>().expression, columns);
		return columns.size() == 1 ? absl::StrCat(table, "_", *columns.begin(), "_check")
		                           : absl::StrCat(table, "_check");
	}
	case ConstraintType::FOREIGN_KEY:
		return absl::StrCat(
		    table, "_",
		    absl::StrJoin(constraint.Cast<ForeignKeyConstraint>().fk_columns, "_", IdentifierNameFormatter()), "_fkey");
	case ConstraintType::NOT_NULL:
		return absl::StrCat(
		    table, "_",
		    base.columns.GetColumn(constraint.Cast<NotNullConstraint>().index).Name().GetIdentifierName(),
		    "_not_null");
	default:
		throw InternalException("Unrecognized constraint type in DefaultConstraintName");
	}
}

void CreateTableInfo::NameConstraints() {
	irs::containers::NodeHashSet<std::string> names;
	for (auto &constraint : constraints) {
		const auto &name = constraint->constraint_name;
		if (!name.empty() && !names.insert(name).second) {
			auto extra_info = Exception::InitializeExtraInfo("ENTRY_ALREADY_EXISTS", optional_idx());
			extra_info["type"] = "Constraint";
			throw CatalogException(extra_info, absl::StrCat("constraint \"", name, "\" for relation \"",
			                                                GetTableName().GetIdentifierName(), "\" already exists"));
		}
	}
	for (auto &constraint : constraints) {
		if (!constraint->constraint_name.empty()) {
			continue;
		}
		auto name = DefaultConstraintName(*this, *constraint);
		auto candidate = name;
		for (idx_t attempt = 1; names.contains(candidate); attempt++) {
			candidate = absl::StrCat(name, attempt);
		}
		names.insert(candidate);
		constraint->constraint_name = std::move(candidate);
	}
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

std::string CreateTableInfo::ToString() const {
	if (query) {
		return absl::StrCat(GetCreatePrefix("TABLE"), QualifiedNameToString(),
		                    TableCatalogEntry::ColumnNamesToSQL(columns), ExtraOptionsToString(), " AS ",
		                    query->ToString());
	}
	return absl::StrCat(GetCreatePrefix("TABLE"), QualifiedNameToString(),
	                    TableCatalogEntry::ColumnsToSQL(columns, constraints), ExtraOptionsToString(), ";");
}

} // namespace duckdb
