#include "iresearch/main/settings.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

namespace duckdb {

bool Settings::TryGetSettingInternal(const ClientContext &context, idx_t setting_index, Value &result) {
	return context.TryGetCurrentUserSetting(setting_index, result);
}

bool Settings::TryGetSettingInternal(const DBConfig &config, idx_t setting_index, Value &result) {
	auto lookup_result = config.TryGetCurrentUserSetting(setting_index, result);
	return lookup_result;
}

bool Settings::TryGetSettingInternal(const DatabaseInstance &db, idx_t setting_index, Value &result) {
	return TryGetSettingInternal(DBConfig::GetConfig(db), setting_index, result);
}

void Settings::SetSettingInternal(DBConfig &config, idx_t setting_index, SetScope scope, Value target_value) {
	if (scope != SetScope::GLOBAL) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Attempting to set setting with index ", setting_index,
		                        " with non-global scope, but no ClientContext was provided"));
	}
	config.SetOption(setting_index, std::move(target_value));
}

void Settings::SetSettingInternal(ClientContext &context, idx_t setting_index, SetScope scope, Value target_value) {
	if (scope == SetScope::GLOBAL) {
		SetSettingInternal(DBConfig::GetConfig(context), setting_index, scope, std::move(target_value));
		return;
	}
	auto &client_config = ClientConfig::GetConfig(context);
	client_config.user_settings.SetUserSetting(setting_index, std::move(target_value));
}

Value Settings::FormatDisplayValue(ClientContext &context, const Value &value) {
	if (!value.IsNull() && value.type().id() == LogicalTypeId::BOOLEAN) {
		return Value(BooleanValue::Get(value) ? "on" : "off");
	}
	return value.CastAs(context, LogicalType::VARCHAR);
}

void Settings::ResolveCurrentValues(ClientContext &context, std::vector<std::string> &config) {
	for (auto &entry : config) {
		if (entry.find('=') != std::string::npos) {
			continue;
		}
		Value value;
		if (!context.TryGetCurrentSetting(NoCheck, Identifier(entry), value)) {
			THROW_SQL_ERROR_FROM_DATA(Catalog::UnrecognizedConfigurationError(context, Identifier(entry)));
		}
		absl::StrAppend(&entry, "=", FormatDisplayValue(context, value).ToString());
	}
}

void Settings::ApplyConfigChange(std::vector<std::string> &config, const std::vector<std::string> &set_config,
                                 const std::vector<std::string> &reset_config, bool reset_all_config) {
	if (reset_all_config) {
		config.clear();
	}
	for (auto &key : reset_config) {
		std::erase_if(config, [&](std::string_view entry) { return ConfigKey(entry) == key; });
	}
	for (auto &entry : set_config) {
		const auto key = ConfigKey(entry);
		auto it = absl::c_find_if(config, [&](std::string_view existing) { return ConfigKey(existing) == key; });
		if (it == config.end()) {
			config.emplace_back(entry);
		} else {
			*it = entry;
		}
	}
}

std::string Settings::ConfigNameToSQL(std::string_view name) {
	if (name.empty()) {
		return {};
	}
	absl::ConsumeSuffix(&name, ".");
	return absl::StrJoin(absl::StrSplit(name, '.'), ".", SQLIdentifierFormatter());
}

Identifier Settings::PathName(const std::vector<Identifier> &path) {
	return Identifier(absl::StrJoin(path, ".", IdentifierNameFormatter()));
}

std::string Settings::ConfigToSQL(std::string_view entry) {
	const auto key = ConfigKey(entry);
	auto result = ConfigNameToSQL(key);
	if (key.size() == entry.size()) {
		result += " FROM CURRENT";
		return result;
	}
	const auto value = ConfigValue(entry);
	if (!absl::EqualsIgnoreCase(key, "search_path")) {
		absl::StrAppend(&result, " TO ", SQLString::ToString(value));
		return result;
	}
	auto paths = CatalogSearchEntry::ParseList(value);
	if (paths.empty()) {
		result += " TO ''";
		return result;
	}
	absl::StrAppend(&result, " TO ", absl::StrJoin(paths, ", ", [](std::string *out, const CatalogSearchEntry &path) {
		                absl::StrAppend(out, path.GetCatalog().empty()
		                                         ? SQLString::ToString(path.GetSchema().GetIdentifierName())
		                                         : path.ToString());
	                }));
	return result;
}

bool Settings::IsValidCustomName(std::string_view name) {
	bool separated = false;
	bool part_start = true;
	for (const auto c : name) {
		if (c == '.') {
			if (part_start) {
				return false;
			}
			separated = true;
			part_start = true;
		} else if (absl::ascii_isalpha(c) || c == '_' || static_cast<unsigned char>(c) >= 0x80) {
			part_start = false;
		} else if (part_start || (!absl::ascii_isdigit(c) && c != '$')) {
			return false;
		}
	}
	return separated && !part_start;
}

void Settings::CheckCustomName(const Identifier &name) {
	const auto &text = name.GetIdentifierName();
	if (text.find('.') != std::string::npos && !IsValidCustomName(text)) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INVALID_NAME), ERR_MSG("invalid configuration parameter name \"", text, "\""),
		    ERR_DETAIL("Custom parameter names must be two or more simple identifiers separated by dots."));
	}
}

bool Settings::IsCustomName(const Identifier &name) {
	CheckCustomName(name);
	return name.GetIdentifierName().find('.') != std::string::npos;
}

std::optional<SettingAccess> Settings::GetAccess(ClientContext &context, const Identifier &name) {
	auto &config = DBConfig::GetConfig(context);
	std::optional<SettingAccess> access;
	ExtensionOption extension_option;
	if (auto option = DBConfig::GetOptionByName(name)) {
		access = option->access;
	} else if (config.TryGetExtensionOption(name, extension_option)) {
		access = extension_option.access;
	} else if (IsValidCustomName(name.GetIdentifierName())) {
		access = SettingAccess();
	}
	if (access && config.credential_settings.count(name)) {
		access->secret = true;
	}
	return access;
}

void Settings::CheckValue(ClientContext &context, const Identifier &name, const Value &value) {
	if (auto option = DBConfig::GetOptionByName(name)) {
		value.CastAs(context, DBConfig::ParseLogicalType(option->parameter_type));
		return;
	}
	auto &config = DBConfig::GetConfig(context);
	ExtensionOption extension_option;
	if (!config.TryGetExtensionOption(name, extension_option)) {
		if (IsCustomName(name)) {
			return;
		}
		THROW_SQL_ERROR_FROM_DATA(Catalog::UnrecognizedConfigurationError(context, name));
	}
	value.CastAs(context, extension_option.type);
}

bool Settings::MayChange(const RoleAccess &role, const SettingAccess &access, SetScope scope) {
	if (access.context == SettingContext::INTERNAL) {
		return false;
	}
	return role.is_superuser || (scope != SetScope::GLOBAL && access.context != SettingContext::SUPERUSER);
}

void Settings::CheckChange(const RoleAccess &role, const Identifier &name, const SettingAccess &access,
                           SetScope scope) {
	if (MayChange(role, access, scope)) {
		return;
	}
	if (access.context == SettingContext::INTERNAL) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
		                ERR_MSG("parameter \"", name.GetIdentifierName(), "\" cannot be changed"));
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
	                ERR_MSG("permission denied to set parameter \"", name.GetIdentifierName(), "\""),
	                ERR_DETAIL(scope == SetScope::GLOBAL
	                               ? "Only roles with the SUPERUSER attribute may change the server-wide value of a "
	                                 "parameter."
	                               : "Only roles with the SUPERUSER attribute may change this parameter."));
}

bool Settings::CanRead(const RoleAccess &role, const SettingAccess &access) {
	if (access.secret) {
		return role.is_superuser;
	}
	return !access.superuser_read ||
	       Check<AclMode::Usage>(role, PrivilegeTarget::Role(RoleCapability::ReadAllSettings));
}

void Settings::CheckRead(ClientContext &context, const Identifier &name, const RoleAccess &role) {
	auto access = GetAccess(context, name);
	if (access && !CanRead(role, *access)) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
		    ERR_MSG("permission denied to examine \"", name.GetIdentifierName(), "\""),
		    ERR_DETAIL(access->secret
		                   ? "Only roles with the SUPERUSER attribute may examine this parameter."
		                   : "Only roles with privileges of the \"pg_read_all_settings\" role may examine this parameter."));
	}
}

bool Settings::IsVisible(ClientContext &context, const RoleAccess &role, const Identifier &name) {
	if (DBConfig::GetConfig(context).hidden_settings.count(name)) {
		return false;
	}
	auto access = GetAccess(context, name);
	return !access || (!access->no_show_all && CanRead(role, *access));
}

} // namespace duckdb
