//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/vacuum_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/parser/tableref.hpp"

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_ptr.hpp"
namespace duckdb {
class Catalog;
class CatalogEntry;
class SchemaCatalogEntry;
class Serializer;
class Deserializer;

enum class VacuumMaintenance : uint8_t { NONE, COMPACT, FLUSH, PACK };
enum class VacuumScope : uint8_t { TABLE, INDEX, SCHEMA, DATABASE, ALL };

std::string VacuumMaintenanceOption(VacuumMaintenance maintenance, VacuumScope scope);

struct VacuumOptions {
	VacuumOptions() : vacuum(false), analyze(false) {
	}

	bool vacuum;
	bool analyze;
	VacuumMaintenance maintenance = VacuumMaintenance::NONE;
	VacuumScope scope = VacuumScope::TABLE;

	void Serialize(Serializer &serializer) const;
	static VacuumOptions Deserialize(Deserializer &deserializer);
};

struct BoundVacuumMaintenance {
	VacuumMaintenance maintenance = VacuumMaintenance::NONE;
	VacuumScope scope = VacuumScope::TABLE;
	optional_ptr<Catalog> catalog;
	optional_ptr<SchemaCatalogEntry> schema;
	optional_ptr<CatalogEntry> entry;
};

struct VacuumInfo : public ParseInfo {
public:
	static constexpr const ParseInfoType TYPE = ParseInfoType::VACUUM_INFO;

public:
	explicit VacuumInfo(VacuumOptions options);

	const VacuumOptions options;
	std::vector<Identifier> columns;
	bool has_table;
	std::unique_ptr<TableRef> ref;

public:
	std::unique_ptr<VacuumInfo> Copy();
	std::string ToString() const;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParseInfo> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
