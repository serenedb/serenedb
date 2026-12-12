#include "iresearch/execution/operator/schema/physical_create_database.hpp"
#include "iresearch/execution/operator/schema/physical_create_foreign_server.hpp"
#include "iresearch/execution/operator/schema/physical_create_function.hpp"
#include "iresearch/execution/operator/schema/physical_create_job.hpp"
#include "iresearch/execution/operator/schema/physical_create_role.hpp"
#include "iresearch/execution/operator/schema/physical_create_schema.hpp"
#include "iresearch/execution/operator/schema/physical_create_sequence.hpp"
#include "iresearch/execution/operator/schema/physical_create_tablespace.hpp"
#include "iresearch/execution/operator/schema/physical_create_subscription.hpp"
#include "iresearch/execution/operator/schema/physical_create_property_graph.hpp"
#include "iresearch/execution/operator/schema/physical_create_tokenizer.hpp"
#include "iresearch/execution/operator/schema/physical_create_trigger.hpp"
#include "iresearch/execution/operator/schema/physical_create_type.hpp"
#include "iresearch/execution/operator/schema/physical_create_view.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/parser/parsed_data/create_trigger_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_create.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalCreate &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_CREATE_SEQUENCE:
		return Make<PhysicalCreateSequence>(unique_ptr_cast<CreateInfo, CreateSequenceInfo>(std::move(op.info)),
		                                    op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_TRIGGER:
		return Make<PhysicalCreateTrigger>(unique_ptr_cast<CreateInfo, CreateTriggerInfo>(std::move(op.info)),
		                                   op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_JOB:
		return Make<PhysicalCreateJob>(unique_ptr_cast<CreateInfo, CreateJobInfo>(std::move(op.info)),
		                               op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_ROLE:
		return Make<PhysicalCreateRole>(unique_ptr_cast<CreateInfo, CreateRoleInfo>(std::move(op.info)),
		                                op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_DATABASE:
		return Make<PhysicalCreateDatabase>(unique_ptr_cast<CreateInfo, CreateDatabaseInfo>(std::move(op.info)),
		                                    op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_FOREIGN_SERVER:
		return Make<PhysicalCreateForeignServer>(
		    unique_ptr_cast<CreateInfo, CreateForeignServerInfo>(std::move(op.info)), op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_TOKENIZER:
		return Make<PhysicalCreateTokenizer>(unique_ptr_cast<CreateInfo, CreateTokenizerInfo>(std::move(op.info)),
		                                     op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_PROPERTY_GRAPH:
		return Make<PhysicalCreatePropertyGraph>(
		    unique_ptr_cast<CreateInfo, CreatePropertyGraphInfo>(std::move(op.info)), op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_TABLESPACE:
		return Make<PhysicalCreateTablespace>(unique_ptr_cast<CreateInfo, CreateTablespaceInfo>(std::move(op.info)),
		                                      op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_SUBSCRIPTION:
		return Make<PhysicalCreateSubscription>(unique_ptr_cast<CreateInfo, CreateSubscriptionInfo>(std::move(op.info)),
		                                        op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_VIEW:
		return Make<PhysicalCreateView>(unique_ptr_cast<CreateInfo, CreateViewInfo>(std::move(op.info)),
		                                op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_SCHEMA:
		return Make<PhysicalCreateSchema>(unique_ptr_cast<CreateInfo, CreateSchemaInfo>(std::move(op.info)),
		                                  op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_MACRO:
		return Make<PhysicalCreateFunction>(unique_ptr_cast<CreateInfo, CreateMacroInfo>(std::move(op.info)),
		                                    op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_TYPE: {
		const bool exists = op.info->on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT && op.schema &&
		                    op.schema->GetEntry(op.schema->GetCatalogTransaction(context), CatalogType::TYPE_ENTRY,
		                                        op.info->GetQualifiedName().Name());
		auto &create = Make<PhysicalCreateType>(unique_ptr_cast<CreateInfo, CreateTypeInfo>(std::move(op.info)),
		                                        op.estimated_cardinality);
		if (!op.children.empty() && !exists) {
			D_ASSERT(op.children.size() == 1);
			auto &plan = CreatePlan(*op.children[0]);
			create.children.push_back(plan);
		}
		return create;
	}
	default:
		throw NotImplementedException("Unimplemented type for logical simple create");
	}
}

} // namespace duckdb
