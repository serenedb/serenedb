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

void PhysicalSet::SetExtensionVariable(ClientContext &context, ExtensionOption &extension_option,
                                       const Identifier &name, SetScope scope, const Value &value) {
	// Resolve AUTOMATIC against the option's default_scope first so downstream
	// checks and callbacks work off the effective scope, not the raw one.
	SetScope effective_scope = GetSettingScope(extension_option, scope);

	// Compatibility: a GLOBAL-only option can't be set locally/session, and a
	// SESSION-only option can't be set locally.
	if ((extension_option.default_scope == SetScope::GLOBAL && effective_scope != SetScope::GLOBAL) ||
	    (extension_option.default_scope == SetScope::SESSION && effective_scope == SetScope::LOCAL)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
		                ERR_MSG("parameter ", SQLQuotedIdentifier::ToString(name), " cannot be set locally"));
	}
	// Global writes are DB-wide and shouldn't land mid-transaction.
	if (effective_scope == SetScope::GLOBAL && !context.transaction.IsAutoCommit()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
		                ERR_MSG("parameter ", SQLQuotedIdentifier::ToString(name),
		                        " is global and cannot be set inside a transaction"));
	}

	Value target_value = value.CastAs(context, extension_option.type);
	context.OnSettingChange(name.GetIdentifierName(), effective_scope,
	                        SessionValue(context, name, extension_option.setting_index));
	if (extension_option.set_function) {
		extension_option.set_function(context, effective_scope, target_value);
	}
	SetGenericVariable(context, extension_option.setting_index.GetIndex(), effective_scope, std::move(target_value));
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
		ExtensionOption extension_option;
		if (!config.TryGetExtensionOption(name, extension_option)) {
			if (Settings::IsCustomName(name)) {
				SetCustomVariable(context, name, scope, value);
				return;
			}
			THROW_SQL_ERROR_FROM_DATA(Catalog::UnrecognizedConfigurationError(context, name));
		}
		const auto variable_scope = GetSettingScope(extension_option, scope);
		if (check_access) {
			Settings::CheckChange(checked_as, name, extension_option.access, variable_scope);
		}
		if (value.IsNull() && extension_option.refuses_null) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG(name.GetIdentifierName(), " setting cannot be NULL"));
		}
		SetExtensionVariable(context, extension_option, name, scope, value);
		if (extension_option.rebind) {
			Rebind(context, variable_scope);
		}
		return;
	}
	SetScope variable_scope = GetSettingScope(*option, scope);
	if (check_access) {
		Settings::CheckChange(checked_as, name, option->access, variable_scope);
	}
	if (!option->default_value) {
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
	    option->get_local ? option->get_local(context)
	                      : SessionValue(context, name, option->default_value ? option->setting_idx : optional_idx()));
	if (option->default_value) {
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

SetScope PhysicalSet::GetSettingScope(const ExtensionOption &option, SetScope variable_scope) {
	return variable_scope == SetScope::AUTOMATIC ? option.default_scope : variable_scope;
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
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Setting \"", option.name, "\" does not have a valid scope defined"));
		}
	}
	if (variable_scope == SetScope::SESSION && option.scope == SettingScopeTarget::GLOBAL_ONLY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
		                ERR_MSG("Setting \"", option.name,
		                        "\" cannot be set as a session variable - it can only be set globally"));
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
