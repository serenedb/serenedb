#include "iresearch/main/settings.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"

#include <absl/algorithm/container.h>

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

void Settings::SetSettingInternal(DatabaseInstance &db, idx_t setting_index, SetScope scope, Value target_value) {
	SetSettingInternal(DBConfig::GetConfig(db), setting_index, scope, std::move(target_value));
}

void Settings::SetSettingInternal(DBConfig &config, idx_t setting_index, SetScope scope, Value target_value) {
	if (scope != SetScope::GLOBAL) {
		throw InternalException(
		    "Attempting to set setting with index %d with non-global scope, but no ClientContext was provided",
		    setting_index);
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

void Settings::ResolveCurrentValues(ClientContext &context, vector<string> &config) {
	for (auto &entry : config) {
		if (entry.find('=') != string::npos) {
			continue;
		}
		Value value;
		if (!context.TryGetCurrentSetting(NoCheck, Identifier(entry), value)) {
			throw Catalog::UnrecognizedConfigurationError(context, Identifier(entry));
		}
		entry += "=" + FormatDisplayValue(context, value).ToString();
	}
}

void Settings::ApplyConfigChange(vector<string> &config, const vector<string> &set_config,
                                 const vector<string> &reset_config, bool reset_all_config) {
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

string Settings::ConfigNameToSQL(std::string_view name) {
	return StringUtil::Join(StringUtil::Split(string(name), '.'), ".",
	                        [](const string &part) { return SQLIdentifier::ToString(part); });
}

Identifier Settings::PathName(const vector<Identifier> &path) {
	return Identifier(
	    StringUtil::Join(path, path.size(), ".", [](const Identifier &part) { return part.GetIdentifierName(); }));
}

string Settings::ConfigToSQL(std::string_view entry) {
	const auto key = ConfigKey(entry);
	auto result = ConfigNameToSQL(key);
	if (key.size() == entry.size()) {
		return result + " FROM CURRENT";
	}
	const string value(ConfigValue(entry));
	if (!StringUtil::CIEquals(key, "search_path")) {
		return result + " TO " + SQLString::ToString(value);
	}
	auto paths = CatalogSearchEntry::ParseList(value);
	if (paths.empty()) {
		return result + " TO ''";
	}
	return result + " TO " + StringUtil::Join(paths, paths.size(), ", ", [](const CatalogSearchEntry &path) {
		       return path.GetCatalog().empty() ? SQLString::ToString(path.GetSchema().GetIdentifierName())
		                                        : path.ToString();
	       });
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
		} else if (StringUtil::CharacterIsAlpha(c) || c == '_' || static_cast<unsigned char>(c) >= 0x80) {
			part_start = false;
		} else if (part_start || (!StringUtil::CharacterIsDigit(c) && c != '$')) {
			return false;
		}
	}
	return separated && !part_start;
}

void Settings::CheckCustomName(const Identifier &name) {
	const auto &text = name.GetIdentifierName();
	if (text.find('.') != string::npos && !IsValidCustomName(text)) {
		throw Exception(
		    {{"error_subtype", "INVALID_NAME"},
		     {"detail", "Custom parameter names must be two or more simple identifiers separated by dots."}},
		    ExceptionType::INVALID_INPUT, StringUtil::Format("invalid configuration parameter name \"%s\"", text));
	}
}

bool Settings::IsCustomName(const Identifier &name) {
	CheckCustomName(name);
	return name.GetIdentifierName().find('.') != string::npos;
}

optional<SettingAccess> Settings::GetAccess(ClientContext &context, const Identifier &name) {
	auto &config = DBConfig::GetConfig(context);
	optional<SettingAccess> access;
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
		Catalog::AutoloadExtensionByConfigName(context, name);
		if (!config.TryGetExtensionOption(name, extension_option)) {
			throw InvalidInputException("Extension parameter %s was not found after autoloading", name);
		}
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
		throw Exception(unordered_map<string, string> {{"error_subtype", "CANT_CHANGE_RUNTIME_PARAM"}},
		                ExceptionType::SETTINGS,
		                StringUtil::Format("parameter \"%s\" cannot be changed", name.GetIdentifierName()));
	}
	throw PermissionException::WithDetail(
	    scope == SetScope::GLOBAL
	        ? "Only roles with the SUPERUSER attribute may change the server-wide value of a parameter."
	        : "Only roles with the SUPERUSER attribute may change this parameter.",
	    "permission denied to set parameter \"%s\"", name.GetIdentifierName());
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
		throw PermissionException::WithDetail(
		    access->secret
		        ? "Only roles with the SUPERUSER attribute may examine this parameter."
		        : "Only roles with privileges of the \"pg_read_all_settings\" role may examine this parameter.",
		    "permission denied to examine \"%s\"", name.GetIdentifierName());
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
