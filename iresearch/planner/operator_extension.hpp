//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator_extension.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/main/extension_callback_manager.hpp"

namespace duckdb {

struct DBConfig;

//! The OperatorExtensionInfo holds static information relevant to the operator extension
struct OperatorExtensionInfo {
	virtual ~OperatorExtensionInfo() {
	}
};

typedef BoundStatement (*bind_function_t)(ClientContext &context, Binder &binder, OperatorExtensionInfo *info,
                                          SQLStatement &statement);

// forward declaration to avoid circular reference
struct LogicalExtensionOperator;

class OperatorExtension {
public:
	bind_function_t Bind; // NOLINT: backwards compatibility

	//! Additional info passed to the CreatePlan & Bind functions
	std::shared_ptr<OperatorExtensionInfo> operator_info;

	virtual std::string GetName() = 0;
	virtual std::unique_ptr<LogicalExtensionOperator> Deserialize(Deserializer &deserializer) = 0;

	virtual ~OperatorExtension() {
	}

	static void Register(DBConfig &config, std::shared_ptr<OperatorExtension> extension);
	static ExtensionCallbackIteratorHelper<std::shared_ptr<OperatorExtension>> Iterate(ClientContext &context) {
		return ExtensionCallbackManager::Get(context).OperatorExtensions();
	}
};

} // namespace duckdb
