#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/external_resource_type_registry.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

//===--------------------------------------------------------------------===//
// register_external_resource_type(name, kind := ..., create_function := ...
//                                 [, status_function, destroy_function, resolve_function])
//===--------------------------------------------------------------------===//

struct RegisterExternalResourceTypeBindData : public TableFunctionData {
	ExternalResourceType type;
};

struct RegisterExternalResourceTypeState : public GlobalTableFunctionState {
	bool done = false;
};

static std::unique_ptr<FunctionData> RegisterExternalResourceTypeBind(ClientContext &context, TableFunctionBindInput &input,
                                                                 std::vector<LogicalType> &return_types,
                                                                 std::vector<Identifier> &names) {
	auto result = std::make_unique<RegisterExternalResourceTypeBindData>();
	auto &type = result->type;

	// Only `name` is positional; kind/create (required) and status/destroy/resolve (optional) are named.
	if (input.inputs[0].IsNull() || StringValue::Get(input.inputs[0]).empty()) {
		throw InvalidInputException("register_external_resource_type: name must not be NULL or empty");
	}
	type.name = StringValue::Get(input.inputs[0]);
	type.origin = "user";
	// Capture the registration-time search path so the (by-name, lazily-resolved) callbacks keep resolving
	// from create_external_resource's internal connection — the same reason views/macros record theirs.
	type.search_path = CatalogSearchEntry::ListToString(ClientData::Get(context).catalog_search_path->GetSetPaths());

	for (auto &np : input.named_parameters) {
		auto key = absl::AsciiStrToLower(np.first.GetIdentifierName());
		auto value = np.second.IsNull() ? std::string() : StringValue::Get(np.second);
		if (key == "kind") {
			type.kind = value;
		} else if (key == "create_function") {
			type.create_function = value;
		} else if (key == "status_function") {
			type.status_function = value;
		} else if (key == "destroy_function") {
			type.destroy_function = value;
		} else if (key == "resolve_function") {
			type.resolve_function = value;
		} else if (key == "list_function") {
			type.list_function = value;
		}
	}
	// The entry itself (required fields, well-formed callback names) is validated by the registry, which
	// enforces the same invariants for extensions registering types directly.

	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");
	return std::move(result);
}

static std::unique_ptr<GlobalTableFunctionState> RegisterExternalResourceTypeInit(ClientContext &context,
                                                                             TableFunctionInitInput &input) {
	return std::make_unique<RegisterExternalResourceTypeState>();
}

static void RegisterExternalResourceTypeFunction(ClientContext &context, TableFunctionInput &data_p,
                                                 DataChunk &output) {
	auto &state = data_p.global_state->Cast<RegisterExternalResourceTypeState>();
	if (state.done) {
		return;
	}
	auto &bind_data = data_p.bind_data->Cast<RegisterExternalResourceTypeBindData>();
	// Append-only: registration never removes or updates, only adds.
	ExternalResourceTypeRegistry::Get(context).Add(bind_data.type);
	output.data[0].Append(Value::BOOLEAN(true));
	state.done = true;
}

//===--------------------------------------------------------------------===//
// duckdb_external_resource_types()
//===--------------------------------------------------------------------===//

static constexpr std::tuple EXTERNAL_RESOURCE_TYPE_COLUMNS {
    Col {"name", &ExternalResourceType::name},
    Col {"kind", &ExternalResourceType::kind},
    Col {"create_function", &ExternalResourceType::create_function},
    Col {"status_function", [](auto &type) { return NonEmptyText(type.status_function); }},
    Col {"destroy_function", [](auto &type) { return NonEmptyText(type.destroy_function); }},
    Col {"resolve_function", [](auto &type) { return NonEmptyText(type.resolve_function); }},
    Col {"list_function", [](auto &type) { return NonEmptyText(type.list_function); }},
    Col {"origin", &ExternalResourceType::origin},
};

static ListedRows<ExternalResourceType> ListExternalResourceTypes(ClientContext &context, TableFunctionInitInput &) {
	return ExternalResourceTypeRegistry::Get(context).List();
}

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//

void RegisterExternalResourceTypeFun::RegisterFunction(BuiltinFunctions &set) {
	TableFunction fn(
	    "register_external_resource_type", FunctionSignature().AddPositionalOnly("name", LogicalType::VARCHAR),
	    RegisterExternalResourceTypeFunction, RegisterExternalResourceTypeBind, RegisterExternalResourceTypeInit);
	fn.GetSignature()
	    .AddKeywordOnly("kind", LogicalType::VARCHAR)
	    .AddKeywordOnly("create_function", LogicalType::VARCHAR)
	    .WithTypedKwargs("options", [](TypedKwargs &kwargs) {
		    kwargs.Add("status_function", LogicalType::VARCHAR)
		        .Add("destroy_function", LogicalType::VARCHAR)
		        .Add("resolve_function", LogicalType::VARCHAR)
		        .Add("list_function", LogicalType::VARCHAR);
	    });

	fn.required_capability = RoleCapability::Superuser;
	set.AddFunction(fn);
}

void DuckDBExternalResourceTypesFun::RegisterFunction(BuiltinFunctions &set) {
	auto function =
	    ListingFunction<EXTERNAL_RESOURCE_TYPE_COLUMNS, ListExternalResourceTypes>("sdb_external_resource_types");
	function.required_capability = RoleCapability::Superuser;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
