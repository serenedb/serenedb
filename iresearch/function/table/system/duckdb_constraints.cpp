#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/parser/constraints/check_constraint.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>

namespace duckdb {
namespace {

struct ListedConstraint {
	ListedConstraint(SchemaCatalogEntry &schema, TableCatalogEntry &table, const Constraint &constraint, idx_t index);

	std::string Name() const;

	SchemaCatalogEntry &schema;
	TableCatalogEntry &entry;
	const Constraint &constraint;
	idx_t index;
	std::string_view type;
	std::string_view name_suffix;
	std::vector<LogicalIndex> column_indexes;
	std::vector<Identifier> column_names;
	std::vector<Identifier> referenced_columns;
	Identifier referenced_table;
	ConstraintCheckMode check_mode = ConstraintCheckMode::DEFAULT;
};

ListedConstraint::ListedConstraint(SchemaCatalogEntry &schema, TableCatalogEntry &table, const Constraint &constraint,
                                   idx_t index)
    : schema(schema), entry(table), constraint(constraint), index(index) {
	switch (constraint.type) {
	case ConstraintType::CHECK:
		type = "CHECK";
		name_suffix = "check";
		ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
		    *constraint.Cast<CheckConstraint>().expression,
		    [&](const ColumnRefExpression &column) { column_names.emplace_back(column.GetColumnName()); });
		break;
	case ConstraintType::NOT_NULL:
		type = "NOT NULL";
		name_suffix = "not_null";
		column_indexes.push_back(constraint.Cast<NotNullConstraint>().index);
		break;
	case ConstraintType::UNIQUE: {
		auto &unique = constraint.Cast<UniqueConstraint>();
		type = unique.IsPrimaryKey() ? "PRIMARY KEY" : "UNIQUE";
		name_suffix = unique.IsPrimaryKey() ? "pkey" : "key";
		check_mode = unique.check_mode;
		if (unique.HasIndex()) {
			column_indexes.push_back(unique.GetIndex());
		} else {
			column_names = unique.GetColumnNames();
		}
		break;
	}
	case ConstraintType::FOREIGN_KEY: {
		auto &foreign_key = constraint.Cast<ForeignKeyConstraint>();
		type = "FOREIGN KEY";
		name_suffix = "fkey";
		column_names = foreign_key.fk_columns;
		referenced_columns = foreign_key.pk_columns;
		referenced_table = foreign_key.info.table;
		break;
	}
	default:
		throw NotImplementedException("Unimplemented constraint for sdb_constraints");
	}
	if (column_indexes.empty()) {
		for (auto name : column_names) {
			column_indexes.push_back(table.GetColumnIndex(name));
		}
	} else {
		for (auto column : column_indexes) {
			column_names.push_back(table.GetColumn(column).GetName());
		}
	}
}

std::string ListedConstraint::Name() const {
	if (!constraint.constraint_name.empty()) {
		return constraint.constraint_name;
	}
	auto name = absl::StrCat(entry.name.GetIdentifierName(), "_");
	for (auto *columns : {&column_names, &referenced_columns}) {
		for (auto &column : *columns) {
			absl::StrAppend(&name, absl::AsciiStrToLower(column.GetIdentifierName()), "_");
		}
	}
	absl::StrAppend(&name, name_suffix);
	return name;
}

constexpr std::tuple CONSTRAINT_COLUMNS {
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", listed::DATABASE_OID},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"schema_oid", listed::SCHEMA_OID},
    Col {"table_name", listed::NAME},
    Col {"table_oid", listed::OID},
    Col {"constraint_index", &ListedConstraint::index},
    Col {"constraint_type", &ListedConstraint::type},
    Col {"constraint_text", [](auto &row) { return row.constraint.ToString(); }},
    Col {"expression",
         [](auto &row) {
	         return row.constraint.type == ConstraintType::CHECK
	                    ? std::optional {row.constraint.template Cast<CheckConstraint>().expression->ToString()}
	                    : std::nullopt;
         }},
    Col {"constraint_column_indexes",
         [](auto &row) { return row.column_indexes | std::views::transform(&LogicalIndex::index); }},
    Col {"constraint_column_names", &ListedConstraint::column_names},
    Col {"constraint_name", &ListedConstraint::Name},
    Col {"referenced_table", [](auto &row) { return NonEmptyText(row.referenced_table.GetIdentifierName()); }},
    Col {"referenced_column_names", &ListedConstraint::referenced_columns},
    Col {"constraint_check_mode", [](auto &row) { return magic_enum::enum_name(row.check_mode); }},
};

bool IsPrimaryKeySide(const Constraint &constraint) {
	return constraint.type == ConstraintType::FOREIGN_KEY &&
	       constraint.Cast<ForeignKeyConstraint>().info.type == ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE;
}

ListedRows<ListedConstraint> ListConstraints(ClientContext &context, TableFunctionInitInput &input) {
	std::vector<ListedConstraint> rows;
	for (SchemaCatalogEntry &schema : ListedSchemas(context, input, {CatalogType::TABLE_ENTRY})) {
		std::vector<TableCatalogEntry *> tables;
		ScanListed<TableCatalogEntry>(context, schema, [&](TableCatalogEntry &table) { tables.push_back(&table); });
		absl::c_sort(tables, [](auto *x, auto *y) { return x->name < y->name; });
		for (auto *table : tables) {
			for (auto &constraint : table->GetConstraints()) {
				if (!IsPrimaryKeySide(*constraint)) {
					rows.emplace_back(schema, *table, *constraint, rows.size());
				}
			}
		}
	}
	return rows;
}

} // namespace

void DuckDBConstraintsFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(CatalogListing<CONSTRAINT_COLUMNS, ListConstraints>("sdb_constraints"));
}

} // namespace duckdb
