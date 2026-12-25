
#pragma once

#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"

namespace duckdb {

struct IcebergTable;

class IcebergTableSchemaVersion : public TableCatalogEntry {
public:
	IcebergTableSchemaVersion(IcebergTable &table_info, Catalog &catalog, SchemaCatalogEntry &schema,
	                          CreateTableInfo &info, optional_idx schema_id);

	static virtual_column_map_t VirtualColumns(int32_t iceberg_version);
	virtual_column_map_t GetVirtualColumns() const override;
	std::vector<column_t> GetRowIdColumns() const override;

public:
	const ColumnList &GetColumns() const override;

	std::unique_ptr<BaseStatistics> GetStatistics(ClientContext &context, column_t column_id) override;
	void PrepareIcebergScanFromEntry(ClientContext &context) const;
	TableFunction GetScanFunction(ClientContext &context, std::unique_ptr<FunctionData> &bind_data) override;
	TableFunction GetScanFunction(ClientContext &context, std::unique_ptr<FunctionData> &bind_data,
	                              const EntryLookupInfo &lookup) override;
	TableStorageInfo GetStorageInfo(ClientContext &context) override;
	std::string_view GetStorageLocation() const override;

	LogicalType GetExpectedTypeForInsert(const ColumnDefinition &column) const override;
	std::unique_ptr<Expression> GetDefaultExpressionForColumn(ClientContext &context, const LogicalType &input_type,
	                                                     const LogicalType &result_type, ColumnBinding binding,
	                                                     const Expression &constant_value) const override;

	void BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj, LogicalUpdate &update,
	                           ClientContext &context) override;

protected:
	ColumnList columns;

public:
	IcebergTable &table_info;
	//! 'schema_id' used to create the entry, or invalid if this is a dummy
	optional_idx schema_id;
};

} // namespace duckdb
