//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_export.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/copy_info.hpp"
#include "iresearch/parser/parsed_data/exported_table_data.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/function/copy_function.hpp"

namespace duckdb {

class LogicalExport : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_EXPORT;

public:
	LogicalExport(CopyFunction function, std::unique_ptr<CopyInfo> copy_info, std::unique_ptr<BoundExportData> exported_tables);

	std::unique_ptr<CopyInfo> copy_info;
	CopyFunction function;
	std::unique_ptr<BoundExportData> exported_tables;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

protected:
	LogicalExport(ClientContext &context, std::unique_ptr<ParseInfo> copy_info, std::unique_ptr<ParseInfo> exported_tables);

	void ResolveTypes() override {
		types.emplace_back(LogicalType::BOOLEAN);
	}

	CopyFunction GetCopyFunction(ClientContext &context, CopyInfo &info);
};

} // namespace duckdb
