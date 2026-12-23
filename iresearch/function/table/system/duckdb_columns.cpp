#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {
namespace {

struct ListedColumn {
	SchemaCatalogEntry &schema;
	StandardEntry &entry;
	idx_t index;
	const Identifier *name;
	const LogicalType *type;
	const ColumnDefinition *definition;
	bool is_nullable;
};

class ListedColumns {
public:
	explicit ListedColumns(std::vector<ListedEntry<StandardEntry>> relations) : relations(std::move(relations)) {
	}

	const ListedColumn *Next(ClientContext &context) {
		for (; relation < relations.size(); relation++, column = 0) {
			if (column == 0) {
				Open(context, relations[relation].entry);
			}
			if (column < column_count) {
				return &Describe(column++);
			}
		}
		return nullptr;
	}
	double Progress() const {
		return relations.empty() ? 100.0
		                         : 100.0 * static_cast<double>(relation) / static_cast<double>(relations.size());
	}

private:
	void Open(ClientContext &context, StandardEntry &entry) {
		switch (entry.type) {
		case CatalogType::TABLE_ENTRY:
			return OpenTable(entry.Cast<TableCatalogEntry>());
		case CatalogType::VIEW_ENTRY:
			return OpenView(context, entry.Cast<ViewCatalogEntry>());
		default:
			throw NotImplementedException({{"catalog_type", std::string(CatalogTypeToString(entry.type))}},
			                              "Unsupported catalog type for sdb_columns");
		}
	}

	void OpenTable(TableCatalogEntry &table) {
		column_count = table.GetColumns().LogicalColumnCount();
		not_null_columns.clear();
		for (auto &constraint : table.GetConstraints()) {
			if (constraint->type == ConstraintType::NOT_NULL) {
				not_null_columns.insert(constraint->Cast<NotNullConstraint>().index.index);
			}
		}
	}

	void OpenView(ClientContext &context, ViewCatalogEntry &view) {
		try {
			view.BindView(context);
		} catch (const std::exception &) {
		}
		view_columns = view.GetColumnInfo();
		if (!view_columns) {
			column_count = 1;
			return;
		}
		view_names = view_columns->names;
		std::copy_n(view.aliases.begin(), std::min(view.aliases.size(), view_names.size()), view_names.begin());
		QueryResult::DeduplicateColumns(view_names, NameCase::Exact);
		column_count = view_columns->types.size();
	}

	const ListedColumn &Describe(idx_t index) {
		auto &[schema, entry] = relations[relation];
		if (entry.type == CatalogType::VIEW_ENTRY) {
			return row.emplace(schema, entry, index, view_columns ? &view_names[index] : nullptr,
			                   view_columns ? &view_columns->types[index] : nullptr, nullptr, true);
		}
		auto &definition = entry.Cast<TableCatalogEntry>().GetColumn(LogicalIndex(index));
		return row.emplace(schema, entry, index, &definition.Name(), &definition.Type(), &definition,
		                   !not_null_columns.contains(index));
	}

	std::vector<ListedEntry<StandardEntry>> relations;
	idx_t relation = 0;
	idx_t column = 0;
	idx_t column_count = 0;
	irs::containers::FlatHashSet<idx_t> not_null_columns;
	std::shared_ptr<ViewColumnInfo> view_columns;
	std::vector<Identifier> view_names;
	std::optional<ListedColumn> row;
};

struct NumericTypeInfo {
	std::optional<int32_t> precision;
	std::optional<int32_t> radix;
	std::optional<int32_t> scale;
};

NumericTypeInfo DescribeNumericType(const LogicalType *type) {
	switch (type ? type->id() : LogicalTypeId::INVALID) {
	case LogicalTypeId::DECIMAL:
		return {DecimalType::GetWidth(*type), 10, DecimalType::GetScale(*type)};
	case LogicalTypeId::HUGEINT:
		return {128, 2, 0};
	case LogicalTypeId::BIGINT:
		return {64, 2, 0};
	case LogicalTypeId::INTEGER:
		return {32, 2, 0};
	case LogicalTypeId::SMALLINT:
		return {16, 2, 0};
	case LogicalTypeId::TINYINT:
		return {8, 2, 0};
	case LogicalTypeId::FLOAT:
		return {24, 2, 0};
	case LogicalTypeId::DOUBLE:
		return {53, 2, 0};
	default:
		return {};
	}
}

std::optional<std::string> ListColumnComment(const ListedColumn &column) {
	Value comment;
	if (column.definition) {
		comment = column.definition->Comment();
	} else if (column.type) {
		comment = column.entry.Cast<ViewCatalogEntry>().GetColumnComment(column.index);
	}
	return comment.IsNull() ? std::nullopt : std::optional {StringValue::Get(comment)};
}

std::optional<std::string> ListColumnDefault(const ListedColumn &column) {
	if (!column.definition) {
		return std::nullopt;
	}
	if (column.definition->Generated()) {
		return column.definition->GeneratedExpression().ToString();
	}
	return column.definition->HasDefaultValue() ? std::optional {column.definition->DefaultValue().ToString()}
	                                            : std::nullopt;
}

const InsertionOrderPreservingMap<std::string> &ListColumnTags(const ListedColumn &column) {
	static const InsertionOrderPreservingMap<std::string> NONE;
	return column.definition ? column.definition->Tags() : NONE;
}

bool IsGeneratedColumn(const ListedColumn &column) {
	return column.definition && column.definition->Generated();
}

constexpr std::tuple COLUMN_COLUMNS {
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", listed::DATABASE_OID},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"schema_oid", listed::SCHEMA_OID},
    Col {"table_name", listed::NAME},
    Col {"table_oid", listed::OID},
    Col {"column_name", [](auto &row) { return row.name ? &row.name->GetIdentifierName() : nullptr; }},
    Col {"column_index", [](auto &row) { return UnsafeNumericCast<int32_t>(row.index + 1); }},
    Col {"comment", ListColumnComment},
    Col {"internal", listed::INTERNAL},
    Col {"column_default", ListColumnDefault},
    Col {"is_nullable", &ListedColumn::is_nullable},
    Col {"data_type", [](auto &row) { return row.type ? std::optional {row.type->ToString()} : std::nullopt; }},
    Col {"data_type_id",
         [](auto &row) { return row.type ? std::optional {static_cast<int64_t>(row.type->id())} : std::nullopt; }},
    Col {"character_maximum_length", [](auto &) { return std::optional<int32_t> {}; }},
    Col {"numeric_precision", [](auto &row) { return DescribeNumericType(row.type).precision; }},
    Col {"numeric_precision_radix", [](auto &row) { return DescribeNumericType(row.type).radix; }},
    Col {"numeric_scale", [](auto &row) { return DescribeNumericType(row.type).scale; }},
    Col {"tags", ListColumnTags},
    Col {"is_generated", IsGeneratedColumn},
    Col {"generation_expression",
         [](auto &row) {
	         return IsGeneratedColumn(row) ? std::optional {row.definition->GeneratedExpression().ToString()}
	                                       : std::nullopt;
         }},
};

ListedColumns ListColumns(ClientContext &context, TableFunctionInitInput &input) {
	std::vector<ListedEntry<StandardEntry>> relations;
	for (SchemaCatalogEntry &schema :
	     ListedSchemas(context, input, {CatalogType::TABLE_ENTRY, CatalogType::VIEW_ENTRY})) {
		Catalog::ScanListedEntries(
		    CatalogEntryRetriever(NoCheck, context), schema, CatalogType::TABLE_ENTRY,
		    [&](CatalogEntry &entry) { relations.emplace_back(schema, entry.Cast<StandardEntry>()); });
	}
	return ListedColumns(std::move(relations));
}

} // namespace

void DuckDBColumnsFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(CatalogListing<COLUMN_COLUMNS, ListColumns>("sdb_columns"));
}

} // namespace duckdb
