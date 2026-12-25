//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/setting_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/enums/set_scope.hpp"

namespace duckdb {
class ClientContext;
class DatabaseInstance;
struct DBConfig;

enum class SettingScope : uint8_t {
	//! Setting is from the global Setting scope
	GLOBAL,
	//! Setting is from the local Setting scope
	LOCAL,
	//! Setting was not fetched from settings, but it was fetched from a secret instead
	SECRET,
	//! The setting was not found or invalid in some other way
	INVALID
};

enum class SettingScopeTarget {
	INVALID,
	//! Setting can be set in global scope only
	GLOBAL_ONLY,
	//! Setting can be set in local scope only
	LOCAL_ONLY,
	//! Setting can be set in both scopes - but defaults to global
	GLOBAL_DEFAULT,
	//! Setting can be set in both scopes - but defaults to local
	LOCAL_DEFAULT
};

struct SettingLookupResult {
public:
	SettingLookupResult() : scope(SettingScope::INVALID) {
	}
	explicit SettingLookupResult(SettingScope scope) : scope(scope) {
		D_ASSERT(scope != SettingScope::INVALID);
	}

public:
	operator bool() { // NOLINT: allow implicit conversion to bool
		return scope != SettingScope::INVALID;
	}

public:
	SettingScope GetScope() {
		D_ASSERT(scope != SettingScope::INVALID);
		return scope;
	}

private:
	SettingScope scope = SettingScope::INVALID;
};

struct SettingCallbackInfo {
	explicit SettingCallbackInfo(ClientContext &context, SetScope scope);
	explicit SettingCallbackInfo(DBConfig &config, optional_ptr<DatabaseInstance> db);

	DBConfig &config;
	optional_ptr<DatabaseInstance> db;
	optional_ptr<ClientContext> context;
	SetScope scope;
	//! Whether the callback fires for a RESET rather than a SET
	bool is_reset = false;
};

enum class SettingContext : uint8_t { USER, SUPERUSER, INTERNAL };

struct SettingAccess {
	SettingContext context = SettingContext::SUPERUSER;
	bool superuser_read = false;
	bool no_show_all = false;
	bool session_identity = false;
	bool secret = false;
};

typedef void (*set_callback_t)(SettingCallbackInfo &info, Value &parameter);
typedef void (*set_global_function_t)(DatabaseInstance *db, DBConfig &config, const Value &parameter);
typedef void (*set_local_function_t)(ClientContext &context, const Value &parameter);
typedef void (*reset_global_function_t)(DatabaseInstance *db, DBConfig &config);
typedef void (*reset_local_function_t)(ClientContext &context);
typedef Value (*get_setting_function_t)(const ClientContext &context);
typedef Value (*get_default_function_t)();

struct ConfigurationOption {
	const char *name;
	const char *description;
	const char *parameter_type;
	set_global_function_t set_global;
	set_local_function_t set_local;
	reset_global_function_t reset_global;
	reset_local_function_t reset_local;
	get_setting_function_t get_setting;
	get_setting_function_t get_local;
	SettingScopeTarget scope;
	const char *default_value;
	set_callback_t set_callback;
	optional_idx setting_idx;
	bool is_debug = false;
	bool is_deprecated = false;
	bool no_reset_all = false;
	bool rebind = false;
	SettingAccess access;
	get_default_function_t get_default = nullptr;
	bool refuses_null = false;

	bool IsGeneric() const {
		return setting_idx.IsValid();
	}
};

struct ConfigurationAlias {
	const char *alias;
	//! The name of the setting this alias refers to
	const char *setting_name;
};

} // namespace duckdb
