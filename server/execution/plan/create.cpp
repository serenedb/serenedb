#include "server/execution/command/create_database.hpp"
#include "server/execution/command/create_foreign_server.hpp"
#include "server/execution/command/create_function.hpp"
#include "server/execution/command/create_job.hpp"
#include "server/execution/command/create_role.hpp"
#include "server/execution/command/create_schema.hpp"
#include "server/execution/command/create_sequence.hpp"
#include "server/execution/command/create_tablespace.hpp"
#include "server/execution/command/create_subscription.hpp"
#include "server/execution/command/create_tokenizer.hpp"
#include "server/execution/command/create_trigger.hpp"
#include "server/execution/command/create_type.hpp"
#include "server/execution/command/create_view.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/parser/parsed_data/create_trigger_info.hpp"
#include "server/parser/parsed_data/create_type_info.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/create.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalCreate &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_CREATE_SEQUENCE:
		return Make<PhysicalCreateSequence>(irs::utils::downCast<CreateSequenceInfo>(std::move(op.info)),
		                                    op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_TRIGGER:
		return Make<PhysicalCreateTrigger>(irs::utils::downCast<CreateTriggerInfo>(std::move(op.info)),
		                                   op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_JOB:
		return Make<PhysicalCreateJob>(irs::utils::downCast<CreateJobInfo>(std::move(op.info)),
		                               op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_ROLE:
		return Make<PhysicalCreateRole>(irs::utils::downCast<CreateRoleInfo>(std::move(op.info)),
		                                op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_DATABASE:
		return Make<PhysicalCreateDatabase>(irs::utils::downCast<CreateDatabaseInfo>(std::move(op.info)),
		                                    op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_FOREIGN_SERVER:
		return Make<PhysicalCreateForeignServer>(
		    irs::utils::downCast<CreateForeignServerInfo>(std::move(op.info)), op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_TOKENIZER:
		return Make<PhysicalCreateTokenizer>(irs::utils::downCast<CreateTokenizerInfo>(std::move(op.info)),
		                                     op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_TABLESPACE:
		return Make<PhysicalCreateTablespace>(irs::utils::downCast<CreateTablespaceInfo>(std::move(op.info)),
		                                      op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_SUBSCRIPTION:
		return Make<PhysicalCreateSubscription>(irs::utils::downCast<CreateSubscriptionInfo>(std::move(op.info)),
		                                        op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_VIEW:
		return Make<PhysicalCreateView>(irs::utils::downCast<CreateViewInfo>(std::move(op.info)),
		                                op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_SCHEMA:
		return Make<PhysicalCreateSchema>(irs::utils::downCast<CreateSchemaInfo>(std::move(op.info)),
		                                  op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_MACRO:
		return Make<PhysicalCreateFunction>(irs::utils::downCast<CreateMacroInfo>(std::move(op.info)),
		                                    op.estimated_cardinality);
	case LogicalOperatorType::LOGICAL_CREATE_TYPE: {
		const bool exists = op.info->on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT && op.schema &&
		                    op.schema->GetEntry(op.schema->GetCatalogTransaction(context), CatalogType::TYPE_ENTRY,
		                                        op.info->GetQualifiedName().Name());
		auto &create = Make<PhysicalCreateType>(irs::utils::downCast<CreateTypeInfo>(std::move(op.info)),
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
