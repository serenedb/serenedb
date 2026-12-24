#include "iresearch/execution/operator/helper/physical_set.hpp"

#include "catalog/session.h"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

Value PhysicalSet::SessionValue(ClientContext &context, const Identifier &name, optional_idx setting_index) {
	if (setting_index.IsValid() && !ClientConfig::GetConfig(context).user_settings.IsSet(setting_index.GetIndex())) {
		return Value();
	}
	Value value;
	context.TryGetCurrentSetting(name, value);
	return value;
}

void PhysicalSet::SetCustomVariable(ClientContext &context, const Identifier &name, SetScope scope,
                                    const Value &value) {
	if (scope == SetScope::GLOBAL) {
		throw CatalogException("option %s cannot be set globally", name);
	}
	Value text(value.IsNull() ? std::string() : value.ToString());
	auto &custom_settings = ClientConfig::GetConfig(context).custom_settings;
	auto previous = custom_settings.find(name.GetIdentifierName());
	context.OnSettingChange(name.GetIdentifierName(), scope,
	                        previous == custom_settings.end() ? Value() : previous->second);
	custom_settings[name.GetIdentifierName()] = std::move(text);
}

void PhysicalSet::SetVariable(ClientContext &context, const Identifier &name, SetScope scope, const Value &value,
                              bool check_access, const sdb::catalog::RoleAccess *role) {
	auto &checked_as = role ? *role : context.Role();
	auto &config = DBConfig::GetConfig(context);
	config.CheckLock(name);
	auto option = DBConfig::GetOptionByName(name);
	if (!option) {
		if (Settings::IsCustomName(name)) {
			SetCustomVariable(context, name, scope, value);
			return;
		}
		Settings::ThrowUnrecognized(context, name);
	}
	SetScope variable_scope = GetSettingScope(*option, scope);
	if (check_access) {
		Settings::CheckChange(checked_as, name, option->access, variable_scope);
	}
	if (value.IsNull() && option->refuses_null) {
		throw InvalidInputException("%s setting cannot be NULL", name.GetIdentifierName());
	}
	if (!option->IsGeneric()) {
		if (variable_scope == SetScope::GLOBAL && !option->set_global) {
			throw CatalogException("option %s cannot be set globally", name);
		}
		if ((variable_scope == SetScope::LOCAL || variable_scope == SetScope::SESSION) && !option->set_local) {
			throw CatalogException("option %s cannot be set locally", name);
		}
	}
	Value input_val = value.CastAs(context, DBConfig::ParseLogicalType(option->parameter_type));
	context.OnSettingChange(
	    name.GetIdentifierName(), variable_scope,
	    option->get_local ? option->get_local(context) : SessionValue(context, name, option->setting_idx));
	if (option->IsGeneric()) {
		if (option->set_callback) {
			SettingCallbackInfo info(context, variable_scope);
			option->set_callback(info, input_val);
		}
		Settings::Set(context, option->setting_idx.GetIndex(), variable_scope, std::move(input_val));
		return;
	}
	switch (variable_scope) {
	case SetScope::GLOBAL: {
		config.SetOption(*option, input_val);
		break;
	}
	case SetScope::LOCAL:
	case SetScope::SESSION:
		// SET LOCAL is tracked for rollback by OnSettingChange; at
		// this layer it applies via the same set_local path as SESSION.
		option->set_local(context, input_val);
		break;
	default:
		throw InternalException("Unsupported SetScope for variable");
	}
}

SetScope PhysicalSet::GetSettingScope(const ConfigurationOption &option, SetScope variable_scope) {
	if (variable_scope == SetScope::AUTOMATIC) {
		if (option.set_local) {
			return SetScope::SESSION;
		}
		if (option.set_global) {
			return SetScope::GLOBAL;
		}
		// generic setting
		switch (option.scope) {
		case SettingScopeTarget::LOCAL_ONLY:
		case SettingScopeTarget::LOCAL_DEFAULT:
			return SetScope::SESSION;
		case SettingScopeTarget::GLOBAL_ONLY:
		case SettingScopeTarget::GLOBAL_DEFAULT:
			return SetScope::GLOBAL;
		default:
			throw InvalidInputException("Setting \"%s\" does not have a valid scope defined", option.name);
		}
	}
	if (variable_scope != SetScope::GLOBAL && option.scope == SettingScopeTarget::GLOBAL_ONLY) {
		throw InvalidInputException("parameter \"%s\" cannot be set locally", option.name);
	}
	if (variable_scope == SetScope::GLOBAL && option.scope == SettingScopeTarget::LOCAL_ONLY) {
		throw InvalidInputException(
		    "Setting \"%s\" cannot be set as a global variable - it can only be set per session", option.name);
	}
	return variable_scope;
}

SourceResultType PhysicalSet::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                              OperatorSourceInput &input) const {
	WarnOutsideTransaction(context.client, scope, "SET LOCAL");
	SetVariable(context.client, Identifier{name.AsView()}, scope, value, false);
	return SourceResultType::FINISHED;
}

void PhysicalSet::WarnOutsideTransaction(ClientContext &context, SetScope scope, std::string_view statement) {
	if (scope != SetScope::LOCAL || !context.Session().AutoCommit()) {
		return;
	}
	const auto msg = absl::StrCat(statement, " can only be used in transaction blocks");
	if (!context.EmitWarning(msg.c_str(), "NO_ACTIVE_SQL_TRANSACTION")) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION), ERR_MSG(msg));
	}
}

} // namespace duckdb
