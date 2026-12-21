#include "iresearch/execution/operator/helper/physical_set.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/connection_manager.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/setting_info.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

void PhysicalSet::SetGenericVariable(ClientContext &context, idx_t setting_index, SetScope scope, Value target_value) {
	Settings::Set(context, setting_index, scope, std::move(target_value));
}

void PhysicalSet::Rebind(ClientContext &context, SetScope scope) {
	if (scope != SetScope::GLOBAL) {
		context.BumpBindingGeneration();
		return;
	}
	for (auto &connection : ConnectionManager::Get(context).GetConnectionList()) {
		connection->BumpBindingGeneration();
	}
}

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
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
		                ERR_MSG("option ", SQLQuotedIdentifier::ToString(name), " cannot be set globally"));
	}
	Value text(value.IsNull() ? std::string() : value.ToString());
	auto &custom_settings = ClientConfig::GetConfig(context).custom_settings;
	auto previous = custom_settings.find(name.GetIdentifierName());
	context.OnSettingChange(name.GetIdentifierName(), scope,
	                        previous == custom_settings.end() ? Value() : previous->second);
	custom_settings[name.GetIdentifierName()] = std::move(text);
}

void PhysicalSet::SetVariable(ClientContext &context, const Identifier &name, SetScope scope, const Value &value,
                              bool check_access, optional_ptr<const RoleAccess> role) {
	auto &checked_as = role ? *role : Role(context);
	auto &config = DBConfig::GetConfig(context);
	config.CheckLock(name);
	auto option = DBConfig::GetOptionByName(name);
	if (!option) {
		if (Settings::IsCustomName(name)) {
			SetCustomVariable(context, name, scope, value);
			return;
		}
		THROW_SQL_ERROR_FROM_DATA(Catalog::UnrecognizedConfigurationError(context, name));
	}
	SetScope variable_scope = GetSettingScope(*option, scope);
	if (check_access) {
		Settings::CheckChange(checked_as, name, option->access, variable_scope);
	}
	if (value.IsNull() && option->refuses_null) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG(name.GetIdentifierName(), " setting cannot be NULL"));
	}
	if (!option->IsGeneric()) {
		if (variable_scope == SetScope::GLOBAL && !option->set_global) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
			                ERR_MSG("option ", SQLQuotedIdentifier::ToString(name), " cannot be set globally"));
		}
		if ((variable_scope == SetScope::LOCAL || variable_scope == SetScope::SESSION) && !option->set_local) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
			                ERR_MSG("option ", SQLQuotedIdentifier::ToString(name), " cannot be set locally"));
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
		SetGenericVariable(context, option->setting_idx.GetIndex(), variable_scope, std::move(input_val));
		if (option->rebind) {
			Rebind(context, variable_scope);
		}
		return;
	}
	switch (variable_scope) {
	case SetScope::GLOBAL: {
		auto &db = DatabaseInstance::GetDatabase(context);
		config.SetOption(&db, *option, input_val);
		break;
	}
	case SetScope::LOCAL:
	case SetScope::SESSION:
		// SET LOCAL is tracked for rollback by OnSettingChange; at
		// this layer it applies via the same set_local path as SESSION.
		option->set_local(context, input_val);
		break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported SetScope for variable"));
	}
	if (option->rebind) {
		Rebind(context, variable_scope);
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
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Setting \"", option.name, "\" does not have a valid scope defined"));
		}
	}
	if (variable_scope != SetScope::GLOBAL && option.scope == SettingScopeTarget::GLOBAL_ONLY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
		                ERR_MSG("parameter \"", option.name, "\" cannot be set locally"));
	}
	if (variable_scope == SetScope::GLOBAL && option.scope == SettingScopeTarget::LOCAL_ONLY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
		                ERR_MSG("Setting \"", option.name,
		                        "\" cannot be set as a global variable - it can only be set per session"));
	}
	return variable_scope;
}

SourceResultType PhysicalSet::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                              OperatorSourceInput &input) const {
	WarnOutsideTransaction(context.client, scope, "SET LOCAL");
	SetVariable(context.client, Identifier(std::string_view(name.data(), name.size())), scope, value, false);
	return SourceResultType::FINISHED;
}

void PhysicalSet::WarnOutsideTransaction(ClientContext &context, SetScope scope, const char *statement) {
	if (scope != SetScope::LOCAL || !context.transaction.IsAutoCommit()) {
		return;
	}
	const auto msg = absl::StrCat(statement, " can only be used in transaction blocks");
	if (!context.EmitNotice(irs::pg::NoticeLevel::Warning,
	                        SQL_ERROR_DATA(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION), ERR_MSG(msg)))) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION), ERR_MSG(msg));
	}
}

} // namespace duckdb
