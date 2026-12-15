//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/iceberg_copy_to_file.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/base/thread_annotations.h>
#include "iresearch/execution/operator/persistent/physical_copy_to_file.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"

namespace duckdb {

class IcebergTableSchemaVersion;
struct IcebergCopyOptions;

class IcebergCopyToFile : public PhysicalCopyToFile {
public:
	IcebergCopyToFile(PhysicalPlan &physical_plan, std::vector<LogicalType> types, CopyFunction function,
	                  std::unique_ptr<FunctionData> bind_data, idx_t estimated_cardinality,
	                  std::unique_ptr<BoundCreateTableInfo> ctas_info);

public:
	//! For CTAS: creates the table (once) and applies the resulting copy options (field ids & location)
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;

	//! Apply CopyOptions for Iceberg Tables. Called by the planner, and again from
	//! GetGlobalSinkState for a CTAS, once the table it writes to actually exists.
	void ApplyCopyOptions(IcebergCopyOptions &copy_options);

	//! The table this copy created, for a CTAS. Until GetGlobalSinkState has run this is NULL
	//! Read by the IcebergInsert above this operator, which has no table entry of its own.
	optional_ptr<IcebergTableSchemaVersion> GetCreatedTable() const;

	bool IsCTAS() const {
		return ctas_info != nullptr;
	}

	std::string GetName() const override;
	InsertionOrderPreservingMap<std::string> ParamsToString() const override;

private:
	void EnsureTableCreated(ClientContext &context) const;

private:
	//! Only set for CREATE TABLE AS; the other write paths target a table that already exists.
	//! Carries both what to create and, via its `schema`, the namespace to create it in.
	std::unique_ptr<BoundCreateTableInfo> ctas_info;
	//! Guards the CreateTable request and the entry it produces if the copy is part of a CTAS
	mutable absl::Mutex create_lock;
	mutable optional_ptr<IcebergTableSchemaVersion> created_table ABSL_GUARDED_BY(create_lock);
};

} // namespace duckdb
