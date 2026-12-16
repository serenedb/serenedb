//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_vacuum.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/statement_type.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/parser/parsed_data/vacuum_info.hpp"

namespace duckdb {
class Catalog;
class CatalogEntry;

//! LogicalVacuum represents a simple logical operator that only passes on the parse info
class LogicalVacuum : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_VACUUM;

public:
	LogicalVacuum();
	explicit LogicalVacuum(std::unique_ptr<VacuumInfo> info);

public:
	VacuumInfo &GetInfo() {
		return *info;
	}

public:
	std::unique_ptr<VacuumInfo> info;
	optional_ptr<Catalog> catalog;
	optional_ptr<CatalogEntry> target;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);
	idx_t EstimateCardinality(ClientContext &context) override;
	bool SupportSerialization() const override {
		return info->options.maintenance == VacuumMaintenance::NONE;
	}

protected:
	void ResolveTypes() override {
		types.emplace_back(LogicalType::BOOLEAN);
	}
};

} // namespace duckdb
