//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/helper/physical_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/role_graph.hpp"
#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parser/parsed_data/vacuum_info.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"

namespace duckdb {

struct DBConfig;
struct ConfigurationOption;
struct ExtensionOption;

//! PhysicalSet represents a SET operation (e.g. SET a = 42)
class PhysicalSet : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::SET;

public:
	PhysicalSet(PhysicalPlan &physical_plan, const Identifier &name_p, Value value_p, SetScope scope_p,
	            idx_t estimated_cardinality)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::SET, {LogicalType::BOOLEAN}, estimated_cardinality),
	      name(physical_plan.ArenaRef().MakeString(name_p.GetIdentifierName())), value(std::move(value_p)),
	      scope(scope_p) {
	}

public:
	// Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

	static void SetExtensionVariable(ClientContext &context, ExtensionOption &extension_option, const Identifier &name,
	                                 SetScope scope, const Value &value);

	static void SetVariable(ClientContext &context, const Identifier &name, SetScope scope, const Value &value,
	                        bool check_access = true, optional_ptr<const RoleAccess> role = nullptr);
	static void WarnOutsideTransaction(ClientContext &context, SetScope scope, const char *statement);
	static void SetCustomVariable(ClientContext &context, const Identifier &name, SetScope scope, const Value &value);
	static void SetGenericVariable(ClientContext &context, idx_t setting_index, SetScope scope, Value target_value);
	static Value SessionValue(ClientContext &context, const Identifier &name, optional_idx setting_index);
	static void Rebind(ClientContext &context, SetScope scope);
	static SetScope GetSettingScope(const ConfigurationOption &option, SetScope variable_scope);
	static SetScope GetSettingScope(const ExtensionOption &option, SetScope variable_scope);

public:
	String name;
	const Value value;
	const SetScope scope;
};

} // namespace duckdb
