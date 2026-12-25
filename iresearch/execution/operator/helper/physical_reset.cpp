#include "iresearch/execution/operator/helper/physical_reset.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/execution/operator/helper/physical_set.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace duckdb {

static bool CanResetBelowGlobal(const ConfigurationOption &option) {
	if (option.IsGeneric()) {
		return option.scope != SettingScopeTarget::GLOBAL_ONLY;
	}
	return option.reset_local != nullptr;
}

static bool ResetToStartValue(ClientContext &context, const Identifier &name, SetScope effective_scope) {
	auto &start_values = effective_scope == SetScope::GLOBAL ? DBConfig::GetConfig(context).options.user_options
	                                                         : ClientConfig::GetConfig(context).session_defaults;
	auto entry = start_values.find(name);
	if (entry == start_values.end()) {
		return false;
	}
	PhysicalSet::SetVariable(context, name, effective_scope, entry->second, false);
	return true;
}

bool PhysicalReset::ResetOption(ClientContext &context, DBConfig &config, const ConfigurationOption &option,
                                SetScope variable_scope) {
	const Identifier key {option.name};
	config.CheckLock(key);
	if (ResetToStartValue(context, key, variable_scope)) {
		return true;
	}

	const auto &name = key.GetIdentifierName();
	if (option.IsGeneric()) {
		auto &settings = ClientConfig::GetConfig(context).user_settings;
		const auto setting_index = option.setting_idx.GetIndex();
		Value previous;
		if (variable_scope != SetScope::GLOBAL) {
			if (!settings.IsSet(setting_index)) {
				return false;
			}
			settings.TryGetSetting(config.user_settings, setting_index, previous);
		}
		context.OnSettingChange(name, variable_scope, previous);
		if (option.set_callback) {
			SettingCallbackInfo info(context, variable_scope);
			info.is_reset = true;
			Value reset_val(DBConfig::ParseLogicalType(option.parameter_type));
			DBConfig::TryGetDefaultValue(&option, reset_val);
			option.set_callback(info, reset_val);
		}
		if (variable_scope == SetScope::SESSION || variable_scope == SetScope::LOCAL) {
			settings.ClearSetting(setting_index);
		} else {
			config.ResetGenericOption(setting_index);
		}
		if (option.rebind) {
			PhysicalSet::Rebind(context, variable_scope);
		}
		return true;
	}
	switch (variable_scope) {
	case SetScope::GLOBAL: {
		if (!option.set_global) {
			throw CatalogException("option \"%s\" cannot be reset globally", option.name);
		}
		context.OnSettingChange(name, variable_scope, Value());
		auto &db = DatabaseInstance::GetDatabase(context);
		config.ResetOption(&db, option);
		break;
	}
	case SetScope::LOCAL:
	case SetScope::SESSION: {
		if (!option.reset_local) {
			throw CatalogException("option \"%s\" cannot be reset locally", option.name);
		}
		const auto previous = option.get_local ? option.get_local(context) : option.get_setting(context);
		if (option.get_local && previous.IsNull()) {
			return false;
		}
		option.reset_local(context);
		if (!option.get_local && Value::NotDistinctFrom(previous, option.get_setting(context))) {
			return false;
		}
		context.OnSettingChange(name, variable_scope, previous);
		break;
	}
	default:
		SDB_UNREACHABLE();
	}
	if (option.rebind) {
		PhysicalSet::Rebind(context, variable_scope);
	}
	return true;
}

SourceResultType PhysicalReset::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                OperatorSourceInput &input) const {
	PhysicalSet::WarnOutsideTransaction(context.client, scope, "RESET LOCAL");
	if (scope == SetScope::VARIABLE) {
		// SQL user variables live in a separate namespace from configuration
		// options. PhysicalSetVariable does not notify OnSettingChange
		// either, so skip it here for symmetry — the hook is config-option
		// rollback infrastructure, not variable tracking.
		auto &client_config = ClientConfig::GetConfig(context.client);
		client_config.user_variables.erase(name.AsView());
		return SourceResultType::FINISHED;
	}
	if (name.Empty()) {
		ResetAll(context.client, scope, false);
		return SourceResultType::FINISHED;
	}
	ResetVariable(context.client, Identifier{name.AsView()}, scope);
	return SourceResultType::FINISHED;
}

void PhysicalReset::ResetVariable(ClientContext &context, const Identifier &name, SetScope scope,
                                  optional_ptr<const RoleAccess> check_as) {
	auto &config = DBConfig::GetConfig(context);

	auto option = DBConfig::GetOptionByName(name);
	if (option) {
		const auto variable_scope = PhysicalSet::GetSettingScope(*option, scope);
		if (check_as) {
			Settings::CheckChange(*check_as, name, option->access, variable_scope);
		}
		if (!ResetOption(context, config, *option, variable_scope)) {
			context.OnSettingChange(name.GetIdentifierName(), variable_scope, Value());
		}
		return;
	}
	if (Settings::IsCustomName(name)) {
		PhysicalSet::SetCustomVariable(context, name, scope, Value(std::string()));
		return;
	}
	throw Catalog::UnrecognizedConfigurationError(context, name);
}

void PhysicalReset::ResetAll(ClientContext &context, SetScope scope, bool discard) {
	// RESET ALL / RESET LOCAL ALL: reset every session-level option. Skip
	// GLOBAL-scoped settings — those live DB-wide and PG's RESET ALL does not
	// touch them.
	auto &config = DBConfig::GetConfig(context);
	for (const auto &option : DBConfig::GetOptions()) {
		if ((option.no_reset_all && !(discard && option.access.session_identity)) || !CanResetBelowGlobal(option)) {
			continue;
		}
		auto variable_scope =
		    scope == SetScope::AUTOMATIC ? SetScope::SESSION : PhysicalSet::GetSettingScope(option, scope);
		if (variable_scope == SetScope::GLOBAL) {
			continue;
		}
		ResetOption(context, config, option, variable_scope);
	}
	if (scope == SetScope::GLOBAL) {
		return;
	}
	for (auto &entry : ClientConfig::GetConfig(context).custom_settings) {
		PhysicalSet::SetCustomVariable(context, Identifier(entry.first), scope, Value(std::string()));
	}
}

} // namespace duckdb
