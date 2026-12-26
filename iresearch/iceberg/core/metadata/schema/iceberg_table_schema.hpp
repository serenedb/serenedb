////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/column_index.hpp"
#include <absl/synchronization/mutex.h>
#include <optional>
#include "iresearch/common/types/value.hpp"

#include "iresearch/iceberg/core/metadata/schema/iceberg_column_definition.hpp"
#include "iresearch/iceberg/rest_catalog/objects/schema.hpp"
#include "iresearch/iceberg/rest_catalog/objects/add_schema_update.hpp"

namespace duckdb {

class IcebergTableSchema {
public:
	static std::shared_ptr<IcebergTableSchema> ParseSchema(const rest_api_objects::Schema &schema);
	rest_api_objects::Schema ToRESTObject() const;

public:
	static const IcebergColumnDefinition &GetFromColumnIndex(const std::vector<std::unique_ptr<IcebergColumnDefinition>> &columns,
	                                                         const ColumnIndex &column_index, idx_t depth);
	const irs::containers::NodeHashMap<uint64_t, ColumnIndex> &GetSourceIdMap() const;
	std::optional<ColumnIndex> TryGetColumnIndexByFieldId(idx_t field_id) const;
	optional_ptr<const IcebergColumnDefinition> TryGetColumnByFieldId(idx_t field_id) const;
	const IcebergColumnDefinition &GetColumnByFieldId(idx_t field_id) const;
	optional_ptr<const IcebergColumnDefinition> GetFromPath(const std::vector<Identifier> &path,
	                                                        optional_ptr<optional_idx> names_offset) const;
	optional_ptr<IcebergColumnDefinition> GetMutableFromPath(const std::vector<Identifier> &path,
	                                                         optional_ptr<optional_idx> names_offset);

	std::shared_ptr<IcebergTableSchema> Copy() const;
	std::shared_ptr<IcebergTableSchema> RemoveColumn(const std::string &name, optional_idx &column_id) const;
	const LogicalType &GetColumnTypeFromFieldId(idx_t field_id) const;

	bool Equals(const IcebergTableSchema &other) const;
	void GetFieldIdValues(child_list_t<Value> &values) const;
	Value GetFieldIds() const;

private:
	void InvalidateSourceIdMap();
	static void PopulateSourceIdMap(irs::containers::NodeHashMap<uint64_t, ColumnIndex> &source_to_column_id,
	                                const std::vector<std::unique_ptr<IcebergColumnDefinition>> &columns,
	                                optional_ptr<ColumnIndex> parent);

private:
	mutable absl::Mutex source_id_map_lock;
	mutable bool source_id_map_populated = false;
	mutable irs::containers::NodeHashMap<uint64_t, ColumnIndex> source_to_column_id;

public:
	int32_t schema_id;
	// Nessie Needs this for some reason.
	idx_t last_column_id;
	std::vector<std::unique_ptr<IcebergColumnDefinition>> columns;
	std::vector<int32_t> identifier_field_ids;
};

} // namespace duckdb
