//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/helper/physical_reset.hpp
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
struct ExtensionOption;
struct ConfigurationOption;

//! PhysicalReset represents a RESET operation (e.g. RESET a = 42)
class PhysicalReset : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::RESET;

public:
	PhysicalReset(PhysicalPlan &physical_plan, const Identifier &name_p, SetScope scope_p, idx_t estimated_cardinality)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::RESET, {LogicalType::BOOLEAN}, estimated_cardinality),
	      name(physical_plan.ArenaRef().MakeString(name_p.GetIdentifierName())), scope(scope_p) {
	}

public:
	// Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

	static void ResetAll(ClientContext &context, SetScope scope, bool discard);
	static void ResetVariable(ClientContext &context, const Identifier &name, SetScope scope,
	                          optional_ptr<const RoleAccess> check_as = nullptr);

public:
	const String name;
	const SetScope scope;

private:
	static void ResetOption(ClientContext &context, DBConfig &config, const ConfigurationOption &option,
	                        const char *name, SetScope effective_scope);
	static void ResetExtensionVariable(ClientContext &context, DBConfig &config, const Identifier &name,
	                                   ExtensionOption &extension_option, SetScope effective_scope);
};

} // namespace duckdb
