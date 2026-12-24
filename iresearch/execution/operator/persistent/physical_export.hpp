//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/persistent/physical_export.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <utility>

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/parser/parsed_data/alter_domain_info.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/parsed_data/exported_table_data.hpp"
#include "iresearch/catalog/catalog_entry_map.hpp"
#include "iresearch/catalog/catalog_entry/index_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"

namespace duckdb {

struct ExportEntries {
	std::vector<std::reference_wrapper<CatalogEntry>> schemas;
	std::vector<std::reference_wrapper<CatalogEntry>> custom_types;
	std::vector<std::reference_wrapper<CatalogEntry>> sequences;
	std::vector<std::reference_wrapper<CatalogEntry>> tables;
	std::vector<std::reference_wrapper<CatalogEntry>> views;
	std::vector<std::reference_wrapper<CatalogEntry>> indexes;
	std::vector<std::reference_wrapper<CatalogEntry>> macros;
	std::vector<std::reference_wrapper<CatalogEntry>> tokenizers;
	std::vector<std::reference_wrapper<CatalogEntry>> jobs;
};

void ReorderTableEntries(catalog_entry_vector_t &tables);

//! Parse a file from disk using a specified copy function and return the set of chunks retrieved from the file
class PhysicalExport : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXPORT;

public:
	PhysicalExport(PhysicalPlan &physical_plan, std::vector<LogicalType> types, CopyFunction function,
	               std::unique_ptr<CopyInfo> info, idx_t estimated_cardinality, std::unique_ptr<BoundExportData> exported_tables);

	//! The copy function to use to read the file
	CopyFunction function;
	//! The binding info containing the set of options for reading the file
	std::unique_ptr<CopyInfo> info;
	//! The table info for each table that will be exported
	std::unique_ptr<BoundExportData> exported_tables;

public:
	// Source interface
	std::unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

	static void ExtractEntries(ClientContext &context, std::vector<std::reference_wrapper<SchemaCatalogEntry>> &schemas,
	                           ExportEntries &result);
	static catalog_entry_vector_t GetNaiveExportOrder(ClientContext &context, Catalog &catalog);
	static void OrderEntries(Catalog &catalog, CatalogTransaction transaction, catalog_entry_vector_t &entries);
	static bool QualifyUserTypes(LogicalType &type, const irs::containers::NodeHashMap<idx_t, QualifiedName> &user_types,
	                             bool nested_only = false);
	static optional_ptr<const ColumnDefinition> OwningColumn(CatalogTransaction transaction,
	                                                         const TableCatalogEntry &table, const CatalogEntry &owned);
	static void RemoveNotValidatedConstraints(CreateTypeInfo &info);
	static std::vector<std::unique_ptr<AlterDomainInfo>> CollectNotValidatedConstraints(const TypeCatalogEntry &type,
	                                                                               const Identifier &target_catalog);
	static std::unique_ptr<CreateInfo> IndexCopyInfo(CatalogTransaction transaction, const IndexCatalogEntry &index);

public:
	// Sink interface
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;

	bool ParallelSink() const override {
		return true;
	}
	bool IsSink() const override {
		return true;
	}

public:
	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override;
	std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources() const override;
};

} // namespace duckdb
