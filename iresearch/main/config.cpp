#include "iresearch/main/config.hpp"

#include "iresearch/common/cgroups.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/main/http/http_transport_manager.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/path.hpp"

#ifndef DUCKDB_NO_THREADS
#include "iresearch/common/thread.hpp"
#endif

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <cinttypes>
#include <cstdio>

namespace duckdb {

#ifdef DEBUG
bool DBConfigOptions::debug_print_bindings = false;
#endif
DebugVerificationMode DBConfigOptions::global_verification_mode = DebugVerificationMode::NONE;

#define DUCKDB_SETTING(_PARAM)                                                                                         \
	{                                                                                                                  \
		_PARAM::Name, _PARAM::Description, _PARAM::InputType, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr,    \
		    _PARAM::Scope, _PARAM::DefaultValue, nullptr, _PARAM::SettingIndex, _PARAM::IsDebug, _PARAM::IsDeprecated, \
		    _PARAM::NoResetAll, _PARAM::Rebind, _PARAM::Access                                                         \
	}
#define DUCKDB_SETTING_CALLBACK(_PARAM)                                                                                \
	{                                                                                                                  \
		_PARAM::Name, _PARAM::Description, _PARAM::InputType, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr,    \
		    _PARAM::Scope, _PARAM::DefaultValue, _PARAM::OnSet, _PARAM::SettingIndex, _PARAM::IsDebug,                 \
		    _PARAM::IsDeprecated, _PARAM::NoResetAll, _PARAM::Rebind, _PARAM::Access                                   \
	}
#define DUCKDB_GLOBAL(_PARAM)                                                                                          \
	{                                                                                                                  \
		_PARAM::Name, _PARAM::Description, _PARAM::InputType, _PARAM::SetGlobal, nullptr, _PARAM::ResetGlobal,         \
		    nullptr, _PARAM::GetSetting, nullptr, SettingScopeTarget::INVALID, nullptr, nullptr, optional_idx(),       \
		    _PARAM::IsDebug, _PARAM::IsDeprecated, _PARAM::NoResetAll, _PARAM::Rebind, _PARAM::Access                  \
	}
#define DUCKDB_LOCAL(_PARAM)                                                                                           \
	{                                                                                                                  \
		_PARAM::Name, _PARAM::Description, _PARAM::InputType, nullptr, _PARAM::SetLocal, nullptr, _PARAM::ResetLocal,  \
		    _PARAM::GetSetting, nullptr, SettingScopeTarget::INVALID, nullptr, nullptr, optional_idx(),                \
		    _PARAM::IsDebug, _PARAM::IsDeprecated, _PARAM::NoResetAll, _PARAM::Rebind, _PARAM::Access                  \
	}
#define DUCKDB_GLOBAL_LOCAL(_PARAM)                                                                                    \
	{                                                                                                                  \
		_PARAM::Name, _PARAM::Description, _PARAM::InputType, _PARAM::SetGlobal, _PARAM::SetLocal,                     \
		    _PARAM::ResetGlobal, _PARAM::ResetLocal, _PARAM::GetSetting, _PARAM::GetLocal,                             \
		    SettingScopeTarget::INVALID, nullptr, nullptr, optional_idx(), _PARAM::IsDebug, _PARAM::IsDeprecated,      \
		    _PARAM::NoResetAll, _PARAM::Rebind, _PARAM::Access                                                         \
	}
#define FINAL_SETTING                                                                                                  \
	{                                                                                                                  \
		nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, SettingScopeTarget::INVALID,  \
		    nullptr, nullptr, optional_idx(), false, false, false, false, SettingAccess()                              \
	}

#define DUCKDB_SETTING_ALIAS(_ALIAS, _PARAM)                                                                           \
	{ _ALIAS, _PARAM::Name }
#define FINAL_ALIAS                                                                                                    \
	{ nullptr, nullptr }

static const ConfigurationOption internal_options[] = {
#include "iresearch/main/config_options.gen.inc"
    FINAL_SETTING};

static const ConfigurationAlias setting_aliases[] = {
#include "iresearch/main/config_aliases.gen.inc"
    FINAL_ALIAS};

std::vector<ConfigurationOption> DBConfig::GetOptions() {
	std::vector<ConfigurationOption> options;
	for (idx_t index = 0; internal_options[index].name; index++) {
		options.push_back(internal_options[index]);
	}
	return options;
}

std::vector<ConfigurationAlias> DBConfig::GetAliases() {
	std::vector<ConfigurationAlias> aliases;
	for (idx_t index = 0; index < GetAliasCount(); index++) {
		aliases.push_back(setting_aliases[index]);
	}
	return aliases;
}

SettingCallbackInfo::SettingCallbackInfo(ClientContext &context_p, SetScope scope)
    : config(DBConfig::GetConfig(context_p)), db(context_p.db.get()), context(context_p), scope(scope) {
}

SettingCallbackInfo::SettingCallbackInfo(DBConfig &config, optional_ptr<DatabaseInstance> db)
    : config(config), db(db), context(nullptr), scope(SetScope::GLOBAL) {
}

idx_t DBConfig::GetOptionCount() {
	return sizeof(internal_options) / sizeof(ConfigurationOption) - 1;
}

idx_t DBConfig::GetAliasCount() {
	return sizeof(setting_aliases) / sizeof(ConfigurationAlias) - 1;
}

std::vector<Identifier> DBConfig::GetOptionNames() {
	std::vector<Identifier> names;
	for (idx_t index = 0; internal_options[index].name; index++) {
		names.emplace_back(internal_options[index].name);
	}
	for (idx_t index = 0; setting_aliases[index].alias; index++) {
		names.emplace_back(setting_aliases[index].alias);
	}
	return names;
}

optional_ptr<const ConfigurationOption> DBConfig::GetOptionByIndex(idx_t target_index) {
	if (target_index >= GetOptionCount()) {
		return nullptr;
	}
	return internal_options + target_index;
}

optional_ptr<const ConfigurationAlias> DBConfig::GetAliasByIndex(idx_t target_index) {
	if (target_index >= GetAliasCount()) {
		return nullptr;
	}
	return setting_aliases + target_index;
}

static optional_ptr<const ConfigurationOption> FindOptionByName(const Identifier &name) {
	// option name -> option, built once. Names must be lowercase (asserted at build);
	// the lookup lowercases the input first. The array stays for index iteration.
	static const absl::flat_hash_map<std::string_view, const ConfigurationOption *> option_index = [] {
		absl::flat_hash_map<std::string_view, const ConfigurationOption *> m;
		for (idx_t index = 0; internal_options[index].name; index++) {
			D_ASSERT(absl::AsciiStrToLower(internal_options[index].name) == internal_options[index].name);
			m.emplace(internal_options[index].name, &internal_options[index]);
		}
		return m;
	}();
	auto lname = absl::AsciiStrToLower(name.GetIdentifierName());
	if (auto it = option_index.find(lname); it != option_index.end()) {
		return it->second;
	}
	return nullptr;
}

optional_ptr<const ConfigurationOption> DBConfig::GetOptionByName(const Identifier &name) {
	auto option = FindOptionByName(name);
	if (option) {
		return option;
	}
	for (idx_t index = 0; setting_aliases[index].alias; index++) {
		if (setting_aliases[index].alias == name) {
			return FindOptionByName(setting_aliases[index].setting_name);
		}
	}
	return nullptr;
}

void DBConfig::SetOption(const ConfigurationOption &option, const Value &value) {
	SetOption(nullptr, option, value);
}

void DBConfig::SetOptionByName(const Identifier &name, const Value &value) {
	auto option = DBConfig::GetOptionByName(name);
	if (is_user_config) {
		// for user config we just set the option in the `user_options`
		options.user_options[option ? Identifier(option->name) : name] = value;
	}
	if (option) {
		SetOption(*option, value);
		return;
	}

	ExtensionOption extension_option;
	if (TryGetExtensionOption(name, extension_option)) {
		Value target_value = value.DefaultCastAs(extension_option.type);
		SetOption(extension_option.setting_index.GetIndex(), std::move(target_value));
	} else {
		options.unrecognized_options[name] = value;
	}
}

void DBConfig::SetOption(optional_ptr<DatabaseInstance> db, const ConfigurationOption &option, const Value &value) {
	Value input = value.DefaultCastAs(ParseLogicalType(option.parameter_type));
	if (option.default_value) {
		// generic option
		if (option.set_callback) {
			SettingCallbackInfo info(*this, db);
			option.set_callback(info, input);
		}
		user_settings.SetUserSetting(option.setting_idx.GetIndex(), std::move(input));
		return;
	}
	if (!option.set_global) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
		                ERR_MSG("Could not set option \"", option.name, "\" as a global option"));
	}
	absl::MutexLock guard(config_lock);
	D_ASSERT(option.reset_global);
	option.set_global(db.get(), *this, input);
}

void DBConfig::ResetOption(optional_ptr<DatabaseInstance> db, const ConfigurationOption &option) {
	if (option.default_value) {
		// generic option
		user_settings.ClearSetting(option.setting_idx.GetIndex());
		return;
	}
	if (!option.reset_global) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Could not reset option \"", option.name, "\" as a global option"));
	}
	absl::MutexLock guard(config_lock);
	D_ASSERT(option.set_global);
	option.reset_global(db.get(), *this);
}

void DBConfig::SetOption(idx_t setting_index, Value value) {
	user_settings.SetUserSetting(setting_index, std::move(value));
}

void DBConfig::SetOption(const Identifier &name, Value value) {
	optional_ptr<const ConfigurationOption> option;
	auto setting_index = TryGetSettingIndex(name, option);
	if (!setting_index.IsValid()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Unrecognized option ", SQLQuotedIdentifier::ToString(name), " in DBConfig::SetOption"));
	}
	SetOption(setting_index.GetIndex(), std::move(value));
}

void DBConfig::ResetOption(const ExtensionOption &extension_option) {
	auto &default_value = extension_option.default_value;
	auto setting_index = extension_option.setting_index.GetIndex();
	if (!default_value.IsNull()) {
		// Default is not NULL, override the setting
		user_settings.SetUserSetting(setting_index, default_value);
	} else {
		// Otherwise just remove it from the 'set_variables' map
		user_settings.ClearSetting(setting_index);
	}
}

void DBConfig::ResetGenericOption(idx_t setting_index) {
	user_settings.ClearSetting(setting_index);
}

LogicalType DBConfig::ParseLogicalType(std::string_view type) {
	if (absl::EndsWith(type, "[]")) {
		// list - recurse
		auto child_type = ParseLogicalType(type.substr(0, type.size() - 2));
		return LogicalType::LIST(child_type);
	}

	if (absl::EndsWith(type, "]")) {
		// array - recurse
		auto bracket_open_idx = type.rfind('[');
		if (bracket_open_idx == std::string::npos || bracket_open_idx == 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Ill formatted type: '", type, "'"));
		}
		idx_t array_size = 0;
		for (auto length_idx = bracket_open_idx + 1; length_idx < type.size() - 1; length_idx++) {
			if (!isdigit(static_cast<unsigned char>(type[length_idx]))) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Ill formatted array type: '", type, "'"));
			}
			array_size = array_size * 10 + static_cast<idx_t>(type[length_idx] - '0');
		}
		if (array_size == 0 || array_size > ArrayType::MAX_ARRAY_SIZE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Invalid array size: '", type, "'"));
		}
		auto child_type = ParseLogicalType(type.substr(0, bracket_open_idx));
		return LogicalType::ARRAY(child_type, array_size);
	}

	if (absl::StartsWith(type, "MAP(") && absl::EndsWith(type, ")")) {
		// map - recurse
		const auto map_args = type.substr(4, type.size() - 5);
		std::vector<std::string> map_args_vect = StringUtil::SplitWithParentheses(map_args);
		if (map_args_vect.size() != 2) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Ill formatted map type: '", type, "'"));
		}
		absl::StripAsciiWhitespace(&map_args_vect[0]);
		absl::StripAsciiWhitespace(&map_args_vect[1]);
		auto key_type = ParseLogicalType(map_args_vect[0]);
		auto value_type = ParseLogicalType(map_args_vect[1]);
		return LogicalType::MAP(key_type, value_type);
	}

	if (absl::StartsWith(type, "UNION(") && absl::EndsWith(type, ")")) {
		// union - recurse
		const auto union_members_str = type.substr(6, type.size() - 7);
		std::vector<std::string> union_members_vect = StringUtil::SplitWithParentheses(union_members_str);
		child_list_t<LogicalType> union_members;
		for (idx_t member_idx = 0; member_idx < union_members_vect.size(); member_idx++) {
			absl::StripAsciiWhitespace(&union_members_vect[member_idx]);
			std::vector<std::string> union_member_parts = StringUtil::SplitWithParentheses(union_members_vect[member_idx], ' ');
			if (union_member_parts.size() != 2) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Ill formatted union type: ", type));
			}
			absl::StripAsciiWhitespace(&union_member_parts[0]);
			absl::StripAsciiWhitespace(&union_member_parts[1]);
			auto value_type = ParseLogicalType(union_member_parts[1]);
			union_members.emplace_back(std::make_pair(union_member_parts[0], value_type));
		}
		if (union_members.empty() || union_members.size() > UnionType::MAX_UNION_MEMBERS) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Invalid number of union members: '", type, "'"));
		}
		return LogicalType::UNION(union_members);
	}

	if (type == "STRUCT") {
		// empty struct
		return LogicalType::STRUCT({});
	}

	if (absl::StartsWith(type, "STRUCT(") && absl::EndsWith(type, ")")) {
		// struct - recurse
		const auto struct_members_str = type.substr(7, type.size() - 8);
		std::vector<std::string> struct_members_vect = StringUtil::SplitWithParentheses(struct_members_str);
		child_list_t<LogicalType> struct_members;
		for (idx_t member_idx = 0; member_idx < struct_members_vect.size(); member_idx++) {
			absl::StripAsciiWhitespace(&struct_members_vect[member_idx]);
			std::vector<std::string> struct_member_parts = StringUtil::SplitWithParentheses(struct_members_vect[member_idx], ' ');
			if (struct_member_parts.size() != 2) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Ill formatted struct type: ", type));
			}
			absl::StripAsciiWhitespace(&struct_member_parts[0]);
			absl::StripAsciiWhitespace(&struct_member_parts[1]);
			auto value_type = ParseLogicalType(struct_member_parts[1]);
			struct_members.emplace_back(std::make_pair(struct_member_parts[0], value_type));
		}
		return LogicalType::STRUCT(struct_members);
	}

	const auto type_id =
	    absl::EqualsIgnoreCase(type, "ANY") ? LogicalTypeId::ANY : TransformStringToLogicalTypeId(type);
	if (type_id == LogicalTypeId::UNBOUND) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Error while generating extension function overloads - unrecognized logical type ", type));
	}
	return type_id;
}

bool DBConfig::TryGetExtensionOption(const Identifier &name, ExtensionOption &result) const {
	return user_settings.TryGetExtensionOption(name, result);
}

void DBConfig::AddExtensionOption(const Identifier &name, std::string description, LogicalType parameter,
                                  const Value &default_value, set_option_callback_t function,
                                  reset_option_callback_t reset_function, SetScope default_scope, bool no_reset_all,
                                  bool rebind, bool refuses_null, SettingAccess access) {
	ExtensionOption extension_option(std::move(description), std::move(parameter), function, default_value,
	                                 default_scope, false, false);
	extension_option.reset_function = reset_function;
	extension_option.no_reset_all = no_reset_all;
	extension_option.rebind = rebind;
	extension_option.refuses_null = refuses_null;
	extension_option.access = access;
	auto setting_index = user_settings.AddExtensionOption(name, std::move(extension_option));
	// copy over unrecognized options, if they match the new extension option
	auto iter = options.unrecognized_options.find(name);
	if (iter != options.unrecognized_options.end()) {
		user_settings.SetUserSetting(setting_index, iter->second);
		options.unrecognized_options.erase(iter);
	}
	if (!default_value.IsNull() && !user_settings.IsSet(setting_index)) {
		// Default value is set, insert it into the 'set_variables' list
		user_settings.SetUserSetting(setting_index, default_value);
	}
}

void DBConfig::AddExtensionOption(const Identifier &name, std::string description, LogicalType parameter,
                                  const Value &default_value, set_option_callback_t function, SetScope default_scope,
                                  bool is_debug, bool is_deprecated) {
	ExtensionOption extension_option(std::move(description), std::move(parameter), function, default_value,
	                                 default_scope, is_debug, is_deprecated);
	auto setting_index = user_settings.AddExtensionOption(name, std::move(extension_option));
	// copy over unrecognized options, if they match the new extension option
	auto iter = options.unrecognized_options.find(name);
	if (iter != options.unrecognized_options.end()) {
		user_settings.SetUserSetting(setting_index, iter->second);
		options.unrecognized_options.erase(iter);
	}
	if (!default_value.IsNull() && !user_settings.IsSet(setting_index)) {
		// Default value is set, insert it into the 'set_variables' list
		user_settings.SetUserSetting(setting_index, default_value);
	}
}

identifier_map_t<ExtensionOption> DBConfig::GetExtensionSettings() const {
	return user_settings.GetExtensionSettings();
}

bool DBConfig::IsInMemoryDatabase(const char *database_path) {
	if (!database_path) {
		// Entirely empty
		return true;
	}
	if (strlen(database_path) == 0) {
		// '' empty string
		return true;
	}
	if (strcmp(database_path, ":memory:") == 0) {
		return true;
	}
	return false;
}

std::string DBConfig::SystemObjectName(std::string_view name) const {
	return absl::StrCat(options.system_object_prefix, name);
}

CastFunctionSet &DBConfig::GetCastFunctions() {
	return type_manager->GetCastFunctions();
}

const CastFunctionSet &DBConfig::GetCastFunctions() const {
	const auto &manager = *type_manager;
	return manager.GetCastFunctions();
}

TypeManager &DBConfig::GetTypeManager() {
	return *type_manager;
}

CollationBinding &DBConfig::GetCollationBinding() {
	return *collation_bindings;
}

IndexTypeSet &DBConfig::GetIndexTypes() {
	return *index_types;
}

void DBConfig::SetDefaultMaxMemory() {
	auto memory = GetSystemAvailableMemory(*file_system);
	if (memory == DBConfigOptions().maximum_memory) {
		// If GetSystemAvailableMemory returned the default, use it as is
		options.maximum_memory = memory;
	} else {
		// Otherwise, use 80% of the available memory
		options.maximum_memory = memory * 8 / 10;
	}
}

void DBConfig::SetDefaultTempDirectory() {
	if (!options.use_temporary_directory) {
		options.temporary_directory.clear();
	} else if (DBConfig::IsInMemoryDatabase(options.database_path.c_str())) {
		options.temporary_directory = ".tmp";
	} else {
		options.temporary_directory = Path::AddSuffixToPath(options.database_path, ".tmp");
	}
}

void DBConfig::CheckLock(const Identifier &name) {
	if (!Settings::Get<LockConfigurationSetting>(*this)) {
		// not locked
		return;
	}
	static const case_insensitive_set_view_t allowed_settings {"schema", "search_path"};
	if (allowed_settings.contains(name.GetIdentifierName())) {
		// we are always allowed to change these settings
		return;
	}
	if (!options.allowed_configs.empty()) {
		auto option = GetOptionByName(name);
		auto canonical_name = option ? Identifier(option->name) : name;
		if (options.allowed_configs.find(canonical_name) != options.allowed_configs.end()) {
			// settings that are allowed through allowed_configs
			return;
		}
	}
	// not allowed!
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
	                ERR_MSG("Cannot change configuration option ", SQLQuotedIdentifier::ToString(name),
	                        " - the configuration has been locked"));
}

idx_t DBConfig::GetSystemMaxThreads(FileSystem &fs) {
#ifdef DUCKDB_NO_THREADS
	return 1;
#else
	idx_t physical_cores = std::thread::hardware_concurrency();
#ifdef __linux__
	if (const char *slurm_cpus = getenv("SLURM_CPUS_ON_NODE")) {
		idx_t slurm_threads;
		if (TryCast::Operation<string_t, idx_t>(string_t(slurm_cpus), slurm_threads)) {
			return MaxValue<idx_t>(slurm_threads, 1);
		}
	}
	return MaxValue<idx_t>(CGroups::GetCPULimit(fs, physical_cores), 1);
#else
	return MaxValue<idx_t>(physical_cores, 1);
#endif
#endif
}

idx_t DBConfig::GetSystemMaxAsyncThreads(FileSystem &fs) {
#ifdef DUCKDB_NO_THREADS
	return 0;
#else
	return MinValue<idx_t>(4 * GetSystemMaxThreads(fs), 256);
#endif
}

idx_t DBConfig::GetSystemAvailableMemory(FileSystem &fs) {
	// System memory detection
	auto memory = FileSystem::GetAvailableMemory();
	auto available_memory = memory.IsValid() ? memory.GetIndex() : DBConfigOptions().maximum_memory;

#ifdef __linux__
	// Check SLURM environment variables first
	const char *slurm_mem_per_node = getenv("SLURM_MEM_PER_NODE");
	const char *slurm_mem_per_cpu = getenv("SLURM_MEM_PER_CPU");

	if (slurm_mem_per_node) {
		auto limit = ParseMemoryLimitSlurm(slurm_mem_per_node);
		if (limit.IsValid()) {
			return limit.GetIndex();
		}
	} else if (slurm_mem_per_cpu) {
		auto mem_per_cpu = ParseMemoryLimitSlurm(slurm_mem_per_cpu);
		if (mem_per_cpu.IsValid()) {
			idx_t num_threads = GetSystemMaxThreads(fs);
			return mem_per_cpu.GetIndex() * num_threads;
		}
	}

	// Check cgroup memory limit
	auto cgroup_memory_limit = CGroups::GetMemoryLimit(fs);
	if (cgroup_memory_limit.IsValid()) {
		auto cgroup_memory_limit_value = cgroup_memory_limit.GetIndex();
		return std::min(cgroup_memory_limit_value, available_memory);
	}
#endif

	return available_memory;
}

void DBConfig::SetDisabledCompressionMethods(const std::vector<CompressionType> &methods) {
	absl::MutexLock guard(disabled_compression_lock);
	disabled_compression_methods = methods;
}

std::vector<CompressionType> DBConfig::GetDisabledCompressionMethods() const {
	absl::MutexLock guard(disabled_compression_lock);
	return disabled_compression_methods;
}

idx_t DBConfig::ParseMemoryLimit(const std::string &arg) {
	if (arg[0] == '-' || arg == "null" || arg == "none") {
		// infinite
		return NumericLimits<idx_t>::Maximum();
	}

	idx_t result;
	std::string error = StringUtil::TryParseFormattedBytes(arg, result);

	if (!error.empty()) {
		if (error == "Memory cannot be negative") {
			result = DConstants::INVALID_INDEX;
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(error));
		}
	}

	return result;
}

optional_idx DBConfig::ParseMemoryLimitSlurm(const std::string &arg) {
	if (arg.empty()) {
		return optional_idx();
	}

	std::string number_str = arg;
	idx_t multiplier = 1000LL * 1000LL; // Default to MB if no unit specified

	// Check for SLURM-style suffixes
	if (arg.back() == 'K' || arg.back() == 'k') {
		number_str = arg.substr(0, arg.size() - 1);
		multiplier = 1000LL;
	} else if (arg.back() == 'M' || arg.back() == 'm') {
		number_str = arg.substr(0, arg.size() - 1);
		multiplier = 1000LL * 1000LL;
	} else if (arg.back() == 'G' || arg.back() == 'g') {
		number_str = arg.substr(0, arg.size() - 1);
		multiplier = 1000LL * 1000LL * 1000LL;
	} else if (arg.back() == 'T' || arg.back() == 't') {
		number_str = arg.substr(0, arg.size() - 1);
		multiplier = 1000LL * 1000LL * 1000LL * 1000LL;
	}

	// Parse the number
	double limit;
	if (!TryCast::Operation<string_t, double>(string_t(number_str), limit)) {
		return optional_idx();
	}

	if (Value::IsNan(limit)) {
		return optional_idx();
	}
	if (limit < 0) {
		return static_cast<idx_t>(NumericLimits<int64_t>::Maximum());
	}
	idx_t actual_limit;
	// double(idx_max) rounds up to 2^64, so equality already means the product is not representable
	if (limit >= static_cast<double>(NumericLimits<idx_t>::Maximum()) / static_cast<double>(multiplier)) {
		actual_limit = NumericLimits<idx_t>::Maximum();
	} else {
		actual_limit = LossyNumericCast<idx_t>(static_cast<double>(multiplier) * limit);
	}
	if (actual_limit == NumericLimits<idx_t>::Maximum()) {
		return static_cast<idx_t>(NumericLimits<int64_t>::Maximum());
	}
	return actual_limit;
}

OrderType DBConfig::ResolveOrder(ClientContext &context, OrderType order_type) const {
	if (order_type != OrderType::ORDER_DEFAULT) {
		return order_type;
	}
	return Settings::Get<DefaultOrderSetting>(context);
}

SettingLookupResult DBConfig::TryGetCurrentUserSetting(idx_t setting_index, Value &result) const {
	return user_settings.TryGetSetting(setting_index, result);
}

SettingLookupResult DBConfig::TryGetDefaultValue(optional_ptr<const ConfigurationOption> option, Value &result) {
	if (!option || !option->default_value) {
		return SettingLookupResult();
	}
	auto input_type = ParseLogicalType(option->parameter_type);
	result = Value(option->default_value).DefaultCastAs(input_type);
	return SettingLookupResult(SettingScope::GLOBAL);
}

SettingLookupResult DBConfig::TryGetCurrentSetting(const Identifier &key, Value &result) const {
	optional_ptr<const ConfigurationOption> option;
	auto setting_index = TryGetSettingIndex(key, option);
	if (setting_index.IsValid()) {
		auto lookup_result = TryGetCurrentUserSetting(setting_index.GetIndex(), result);
		if (lookup_result) {
			return lookup_result;
		}
	}
	return TryGetDefaultValue(option, result);
}

optional_idx DBConfig::TryGetSettingIndex(const Identifier &name,
                                          optional_ptr<const ConfigurationOption> &option) const {
	auto extension_index = user_settings.TryGetExtensionSettingIndex(name);
	if (extension_index.IsValid()) {
		return extension_index;
	}
	option = GetOptionByName(name);
	if (option) {
		// built-in setting
		return option->setting_idx;
	}
	// unknown setting
	return optional_idx();
}

OrderByNullType DBConfig::ResolveNullOrder(ClientContext &context, OrderType order_type,
                                           OrderByNullType null_type) const {
	if (null_type != OrderByNullType::ORDER_DEFAULT) {
		return null_type;
	}
	auto null_order = Settings::Get<DefaultNullOrderSetting>(context);
	switch (null_order) {
	case DefaultOrderByNullType::NULLS_FIRST:
		return OrderByNullType::NULLS_FIRST;
	case DefaultOrderByNullType::NULLS_LAST:
		return OrderByNullType::NULLS_LAST;
	case DefaultOrderByNullType::NULLS_FIRST_ON_ASC_LAST_ON_DESC:
		return order_type == OrderType::ASCENDING ? OrderByNullType::NULLS_FIRST : OrderByNullType::NULLS_LAST;
	case DefaultOrderByNullType::NULLS_LAST_ON_ASC_FIRST_ON_DESC:
		return order_type == OrderType::ASCENDING ? OrderByNullType::NULLS_LAST : OrderByNullType::NULLS_FIRST;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unknown null order setting"));
	}
}

std::string DBConfig::UserAgent() const {
	const std::string_view version =
	    options.product_version.empty() ? std::string_view(DuckDB::LibraryVersion()) : options.product_version;
	const auto duckdb_api = Settings::Get<DuckDBAPISetting>(*this);
	return absl::StrCat(absl::AsciiStrToLower(options.product_name), "/", version, "(", DuckDB::Platform(), ")",
	                    duckdb_api.empty() ? "" : " ", duckdb_api, options.custom_user_agent.empty() ? "" : " ",
	                    options.custom_user_agent);
}

ExtensionCallbackManager &DBConfig::GetCallbackManager() {
	return *callback_manager;
}

const ExtensionCallbackManager &DBConfig::GetCallbackManager() const {
	return *callback_manager;
}

std::string DBConfig::SanitizeAllowedPath(const std::string &path_p) const {
	auto result = file_system->CanonicalizePath(path_p);
	// allowed_directories/allowed_path always uses forward slashes regardless of the OS
	auto path_sep = file_system->PathSeparator(path_p);
	if (path_sep != "/") {
		absl::StrReplaceAll({{path_sep, "/"}}, &result);
	}
	return result;
}

void DBConfig::AddAllowedConfig(const Identifier &config_name) {
	if (config_name.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Cannot provide an empty string for allowed_configs"));
	}
	static const duckdb::case_insensitive_set_view_t always_disallowed_config {"allowed_configs", "lock_configuration"};
	if (always_disallowed_config.contains(config_name.GetIdentifierName())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Cannot include ", SQLQuotedIdentifier::ToString(config_name), " in allowed_configs"));
	}
	// Validate that the config name refers to a known setting (built-in or extension)
	// and resolve aliases to canonical names
	auto option = GetOptionByName(config_name);
	if (option) {
		// Store the canonical name so alias lookups work in CheckLock
		options.allowed_configs.insert(option->name);
		return;
	}
	ExtensionOption extension_option;
	if (TryGetExtensionOption(config_name, extension_option)) {
		options.allowed_configs.insert(config_name);
		return;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
	                ERR_MSG("Unknown configuration option ", SQLQuotedIdentifier::ToString(config_name),
	                        " in allowed_configs"));
}

void DBConfig::AddAllowedDirectory(const std::string &path) {
	auto allowed_directory = SanitizeAllowedPath(path);
	if (allowed_directory.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Cannot provide an empty string for allowed_directory"));
	}
	// ensure the directory ends with a path separator
	if (!absl::EndsWith(allowed_directory, "/")) {
		allowed_directory += "/";
	}
	absl::MutexLock guard(allowed_paths_lock);
	options.allowed_directories.insert(allowed_directory);
}

void DBConfig::AddAllowedPath(const std::string &path) {
	auto allowed_path = SanitizeAllowedPath(path);
	absl::MutexLock guard(allowed_paths_lock);
	options.allowed_paths.insert(allowed_path);
}

void DBConfig::AddAllowedDatabasePath(const std::string &database_path) {
	AddAllowedPath(database_path);
	AddAllowedPath(absl::StrCat(database_path, ".wal"));
	AddAllowedPath(absl::StrCat(database_path, ".wal.checkpoint"));
	AddAllowedPath(absl::StrCat(database_path, ".wal.recovery"));
}

std::vector<std::string> DBConfig::GetAllowedDirectories() const {
	absl::MutexLock guard(allowed_paths_lock);
	return std::vector<std::string>(options.allowed_directories.begin(), options.allowed_directories.end());
}

std::vector<std::string> DBConfig::GetAllowedPaths() const {
	absl::MutexLock guard(allowed_paths_lock);
	return std::vector<std::string>(options.allowed_paths.begin(), options.allowed_paths.end());
}

bool DBConfig::CanAccessFile(const std::string &input_path, FileType type) {
	if (Settings::Get<EnableExternalAccessSetting>(*this)) {
		// all external access is allowed
		return true;
	}
	std::string path = SanitizeAllowedPath(input_path);

	absl::MutexLock guard(allowed_paths_lock);
	if (options.allowed_paths.count(path) > 0) {
		// path is explicitly allowed
		return true;
	}

	if (options.allowed_directories.empty()) {
		// no prefix directories specified
		return false;
	}
	if (type == FileType::FILE_TYPE_DIR) {
		// make sure directories end with a /
		if (!absl::EndsWith(path, "/")) {
			path += "/";
		}
	}

	std::string prefix;
	for (const auto &allowed_directory : options.allowed_directories) {
		if (absl::StartsWith(path, allowed_directory)) {
			prefix = allowed_directory;
			break;
		}
	}

	if (prefix.empty()) {
		// no common prefix found - path is not inside an allowed directory
		return false;
	}
	D_ASSERT(absl::EndsWith(prefix, "/"));
	return true;
}

void DBConfig::SetHTTPUtil(const std::shared_ptr<HTTPUtil> &new_http_util) {
	http_transport_manager->SetHTTPUtil(new_http_util);
}

HTTPUtil &DBConfig::GetHTTPUtil() const {
	return http_transport_manager->GetHTTPUtil();
}

HTTPTransportManager &DBConfig::GetHTTPTransportManager() {
	return *http_transport_manager;
}

const HTTPTransportManager &DBConfig::GetHTTPTransportManager() const {
	return *http_transport_manager;
}

} // namespace duckdb
