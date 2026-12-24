#include "iresearch/execution/operator/persistent/physical_copy_database.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_data/create_tokenizer_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"

namespace duckdb {

PhysicalCopyDatabase::PhysicalCopyDatabase(PhysicalPlan &physical_plan, std::vector<LogicalType> types,
                                           idx_t estimated_cardinality, std::unique_ptr<CopyDatabaseInfo> info_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::COPY_DATABASE, std::move(types), estimated_cardinality),
      info(std::move(info_p)) {
}

PhysicalCopyDatabase::~PhysicalCopyDatabase() {
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
SourceResultType PhysicalCopyDatabase::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                       OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->target_database);
	for (auto &create_info : info->entries) {
		switch (create_info->type) {
		case CatalogType::SCHEMA_ENTRY:
			catalog.CreateSchema(context.client, create_info->Cast<CreateSchemaInfo>());
			break;
		case CatalogType::VIEW_ENTRY:
			catalog.CreateView(context.client, create_info->Cast<CreateViewInfo>());
			break;
		case CatalogType::SEQUENCE_ENTRY:
			catalog.CreateSequence(context.client, create_info->Cast<CreateSequenceInfo>());
			break;
		case CatalogType::TYPE_ENTRY: {
			auto binder = Binder::CreateBinder(context.client);
			auto &schema = binder->BindSchema(*create_info, AclMode::Create);
			auto bound_info = binder->BindCreateTypeInfo(std::move(create_info), schema, false);
			catalog.CreateType(context.client, *bound_info);
			break;
		}
		case CatalogType::MACRO_ENTRY:
		case CatalogType::TABLE_MACRO_ENTRY: {
			auto binder = Binder::CreateBinder(context.client);
			auto &macro_info = create_info->Cast<CreateMacroInfo>();
			for (auto &macro : macro_info.macros) {
				for (auto *types : {&macro->types, &macro->return_types}) {
					for (auto &type : *types) {
						binder->BindLogicalType(type);
					}
				}
			}
			catalog.CreateFunction(context.client, macro_info);
			break;
		}
		case CatalogType::TOKENIZER_ENTRY:
			catalog.CreateTokenizer(context.client, create_info->Cast<CreateTokenizerInfo>());
			break;
		case CatalogType::TABLE_ENTRY: {
			auto binder = Binder::CreateBinder(context.client);
			auto &schema = binder->BindSchema(*create_info, AclMode::Create);
			auto bound_info =
			    binder->BindCreateTableInfo(std::move(create_info), schema, AlterBindMode::BIND_ON_CREATE);
			catalog.CreateTable(context.client, *bound_info);
			break;
		}
		default:
			throw NotImplementedException("Entry type %s not supported in PhysicalCopyDatabase",
			                              CatalogTypeToString(create_info->type));
		}
	}

	return SourceResultType::FINISHED;
}

} // namespace duckdb
