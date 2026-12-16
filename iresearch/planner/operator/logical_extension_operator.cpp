#include "iresearch/planner/operator/logical_extension_operator.hpp"
#include "iresearch/execution/column_binding_resolver.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/planner/operator_extension.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

void LogicalExtensionOperator::ResolveColumnBindings(ColumnBindingResolver &res, std::vector<ColumnBinding> &bindings) {
	// general case
	// first visit the children of this operator
	for (auto &child : children) {
		res.VisitOperator(*child);
	}
	// now visit the expressions of this operator to resolve any bound column references
	for (auto &expression : expressions) {
		res.VisitExpression(&expression);
	}
	// finally update the current set of bindings to the current set of column bindings
	bindings = GetColumnBindings();
}

void LogicalExtensionOperator::Serialize(Serializer &serializer) const {
	LogicalOperator::Serialize(serializer);
	serializer.WriteProperty(200, "extension_name", GetExtensionName());
}

std::unique_ptr<LogicalOperator> LogicalExtensionOperator::Deserialize(Deserializer &deserializer) {
	auto &context = deserializer.Get<ClientContext &>();
	auto extension_name = deserializer.ReadProperty<std::string>(200, "extension_name");
	for (auto &extension : OperatorExtension::Iterate(context)) {
		if (extension->GetName() == extension_name) {
			return extension->Deserialize(deserializer);
		}
	}
	THROW_SQL_ERROR(ERR_CODE(deserializer.CorruptInputCode()),
	                ERR_MSG("No deserialization method exists for extension: ", extension_name));
}

std::string LogicalExtensionOperator::GetExtensionName() const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("LogicalExtensionOperator::GetExtensionName not implemented which is required for "
	                        "serializing extension operators"));
}

} // namespace duckdb
