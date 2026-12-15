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
namespace duckdb {
class Serializer;
class Deserializer;

struct VacuumOptions {
	VacuumOptions() : vacuum(false), analyze(false) {
	}

	bool vacuum;
	bool analyze;
	std::string serenedb_pragma_option;

	void Serialize(Serializer &serializer) const;
	static VacuumOptions Deserialize(Deserializer &deserializer);
};

struct VacuumInfo : public ParseInfo {
public:
	static constexpr const ParseInfoType TYPE = ParseInfoType::VACUUM_INFO;

public:
	explicit VacuumInfo(VacuumOptions options);

	bool has_table;
	const VacuumOptions options;
	std::vector<Identifier> columns;
	std::unique_ptr<TableRef> ref;

public:
	std::unique_ptr<VacuumInfo> Copy();
	std::string ToString() const;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParseInfo> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
