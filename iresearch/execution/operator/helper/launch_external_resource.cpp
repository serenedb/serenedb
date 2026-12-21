#include "iresearch/execution/operator/helper/launch_external_resource.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/connection.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/external_resources_manager.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/parser/parsed_data/attach_info.hpp"
#include "iresearch/utils/pg/error_mapping.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

LaunchedResource ProvisionExternalResource(ClientContext &client, const std::string &provider,
                                           const irs::containers::NodeHashMap<std::string, Value> &params, const std::string &resource_name,
                                           const Value &adopt_handle) {
	if (provider.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("EXTERNAL RESOURCE: a resource type is required"));
	}
	std::vector<Value> param_keys, param_values;
	for (auto &entry : params) {
		if (entry.second.IsNull()) {
			continue;
		}
		param_keys.emplace_back(entry.first);
		param_values.emplace_back(entry.second.ToString());
	}
	auto params_map =
	    Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, std::move(param_keys), std::move(param_values));

	// Provision on a separate internal connection (the current connection's context lock is held).
	Connection con(DatabaseInstance::GetDatabase(client));
	// resource_name is forwarded only for observability (it labels the recipe-call log entries).
	const auto name_sql = resource_name.empty() ? std::string() : Value(resource_name).ToSQLString();
	// A handle skips create and resolves the given one instead (REGISTER).
	const auto handle_sql = adopt_handle.IsNull() ? std::string() : adopt_handle.ToSQLString();
	auto sql = absl::StrCat("SELECT uri, attached_db_type, result, deleter_function, deleter_payload "
	                        "FROM create_external_resource(",
	                        Value(provider).ToSQLString(), ", params := ", params_map.ToSQLString(),
	                        resource_name.empty() ? "" : ", resource_name := ", name_sql,
	                        adopt_handle.IsNull() ? "" : ", handle := ", handle_sql, ")");
	auto res = con.Query(sql);
	if (res->HasError()) {
		irs::pg::ThrowWithContext(absl::StrCat("EXTERNAL RESOURCE: provisioning '", provider, "' failed"),
		                          res->GetErrorObject());
	}
	if (res->RowCount() == 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("EXTERNAL RESOURCE: create_external_resource returned no rows for '", provider, "'"));
	}
	LaunchedResource out;
	// Read the deleter binding first: the resource now exists but nothing owns it yet, so if it turns out
	// to be unusable below, this is the only chance to tear it down rather than strand it.
	auto rows = res->Collection().GetRows();
	auto del_fn = rows.GetValue(3, 0);
	out.deleter_function = del_fn.IsNull() ? std::string() : StringValue::Get(del_fn);
	out.deleter_payload = rows.GetValue(4, 0);

	auto uri_val = rows.GetValue(0, 0);
	if (uri_val.IsNull()) {
		// A resource without an endpoint is legal (it just cannot be attached), but one provisioned
		// solely in order to attach to it is useless now, so reap it rather than strand it. Only ever
		// reap what we created: a registered handle names a resource the caller merely borrows, and
		// destroying it would tear down something someone else owns. Best-effort, so a teardown failure
		// is logged rather than masking the error below.
		if (adopt_handle.IsNull()) {
			ResourceDeleter(DatabaseInstance::GetDatabase(client), out.deleter_function, out.deleter_payload, provider,
			                resource_name)
			    .TryDelete();
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG("EXTERNAL RESOURCE: provisioning '", provider, "' returned a NULL uri"));
	}
	out.uri = uri_val.ToString();
	auto type_val = rows.GetValue(1, 0);
	out.attached_db_type = type_val.IsNull() ? std::string() : type_val.ToString();
	out.result = rows.GetValue(2, 0);
	return out;
}

//! The statement's options are already in place, so a key the resource also supplies would silently
//! overrule what the user wrote. The resource dictates how it is reached, so refuse instead. Compared
//! by setting, not by key: READWRITE and READ_ONLY are one option under two names.
static void RejectOptionCollision(const AttachInfo &info, const std::string &key) {
	auto setting = AttachOptions::OptionSetting(key);
	for (auto &entry : info.options) {
		if (AttachOptions::OptionSetting(entry.first) == setting) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("EXTERNAL RESOURCE: the resource supplies \"", key,
			                        "\", so it cannot also be given as an option on the statement"));
		}
	}
}

void ApplyLaunchedResource(const LaunchedResource &launched, AttachInfo &info) {
	info.path = launched.uri;
	// A NULL/empty db type falls back to the extension prefix extracted from the uri.
	if (!launched.attached_db_type.empty()) {
		RejectOptionCollision(info, "type");
		info.options["type"] = Value(launched.attached_db_type);
	}
	// The remaining connect options (e.g. token) flow through as attach options.
	if (!launched.result.IsNull()) {
		for (auto &entry : MapValue::GetChildren(launched.result)) {
			auto &kv = StructValue::GetChildren(entry);
			auto key = StringValue::Get(kv[0]);
			if (key == "uri" || key == "attached_db_type") {
				continue;
			}
			RejectOptionCollision(info, key);
			// No option takes NULL: consumers cast and unwrap without checking, so it reads as a value
			// (read_only would come out true). A recipe meaning "no value" omits the key.
			if (kv[1].IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("EXTERNAL RESOURCE: NULL is not supported as a valid option for \"", key,
				                        "\"; omit the key rather than returning NULL"));
			}
			info.options[key] = kv[1];
		}
	}
}

} // namespace duckdb
