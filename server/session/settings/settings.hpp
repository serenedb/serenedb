//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/settings.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/catalog/role_graph.hpp"
#include "server/session/settings/info.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "server/database/access_mode.hpp"
#include "server/formats/arrow/version.hpp"
#include "iresearch/io/cache/validation_mode.hpp"
#include "server/database/checkpoint_abort.hpp"
#include "iresearch/utils/compression/type.hpp"
#include "server/session/debug_order_verification.hpp"
#include "server/session/debug_progress_verification.hpp"
#include "server/session/debug_statement_verification.hpp"
#include "iresearch/vector/debug_verification.hpp"
#include "server/session/settings/dialect_compatibility_mode.hpp"
#include "iresearch/io/files/sync_mode.hpp"
#include "server/planner/filter/reorder.hpp"
#include "server/parser/identifier_case_mode.hpp"
#include "server/function/integer_overflow_mode.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "server/session/output_type.hpp"
#include "iresearch/parallel/thread_pin_mode.hpp"
#include "server/function/window/aggregation_mode.hpp"
#include <optional>
#include "iresearch/parallel/scan_execution_strategy.hpp"
#include "server/parser/parsed_data/transaction_info.hpp"

namespace duckdb {

struct Settings {
	template <class OP, class SOURCE>
	static typename std::enable_if<std::is_enum<typename OP::RETURN_TYPE>::value, typename OP::RETURN_TYPE>::type
	Get(const SOURCE &source) {
		Value result;
		if (TryGetSettingInternal(source, OP::SettingIndex, result) && !result.IsNull()) {
			return EnumFromString<typename OP::RETURN_TYPE>(StringValue::Get(result));
		}
		static const auto default_value = EnumFromString<typename OP::RETURN_TYPE>(OP::DefaultValue);
		return default_value;
	}

	template <class OP, class SOURCE>
	static typename std::enable_if<std::is_same<typename OP::RETURN_TYPE, std::string>::value, std::string>::type
	Get(const SOURCE &source) {
		Value result;
		if (TryGetSettingInternal(source, OP::SettingIndex, result) && !result.IsNull()) {
			return StringValue::Get(result);
		}
		return OP::DefaultValue;
	}

	template <class OP, class SOURCE>
	static typename std::enable_if<std::is_same<typename OP::RETURN_TYPE, bool>::value, bool>::type
	Get(const SOURCE &source) {
		Value result;
		if (TryGetSettingInternal(source, OP::SettingIndex, result) && !result.IsNull()) {
			return BooleanValue::Get(result);
		}
		static constexpr bool default_value = std::string_view(OP::DefaultValue) == "true";
		return default_value;
	}

	template <class OP, class SOURCE>
	static typename std::enable_if<std::is_same<typename OP::RETURN_TYPE, idx_t>::value, idx_t>::type
	Get(const SOURCE &source) {
		Value result;
		if (TryGetSettingInternal(source, OP::SettingIndex, result) && !result.IsNull()) {
			return UBigIntValue::Get(result);
		}
		static const idx_t default_value = StringUtil::ToUnsigned(OP::DefaultValue);
		return default_value;
	}

	template <class OP, class SOURCE>
	static typename std::enable_if<std::is_same<typename OP::RETURN_TYPE, int64_t>::value, int64_t>::type
	Get(const SOURCE &source) {
		Value result;
		if (TryGetSettingInternal(source, OP::SettingIndex, result) && !result.IsNull()) {
			return BigIntValue::Get(result);
		}
		static const int64_t default_value = StringUtil::ToSigned(OP::DefaultValue);
		return default_value;
	}

	template <class SOURCE>
	static void Set(SOURCE &source, idx_t setting_index, SetScope scope, Value target_value) {
		SetSettingInternal(source, setting_index, scope, std::move(target_value));
	}

	template <class OP, class SOURCE>
	static void Set(SOURCE &source, SetScope scope, Value target_value) {
		Set(source, OP::SettingIndex, scope, std::move(target_value));
	}

	//! Format a setting's Value as the text users see in SHOW / pg_settings.
	//! PG-compliant: booleans render as "on"/"off", not "true"/"false".
	DUCKDB_API static Value FormatDisplayValue(ClientContext &context, const Value &value);
	DUCKDB_API static void ResolveCurrentValues(ClientContext &context, std::vector<std::string> &config);
	static std::string_view ConfigKey(std::string_view entry) {
		return entry.substr(0, entry.find('='));
	}
	static std::string_view ConfigValue(std::string_view entry) {
		const auto separator = entry.find('=');
		return separator == std::string_view::npos ? std::string_view() : entry.substr(separator + 1);
	}
	DUCKDB_API static void ApplyConfigChange(std::vector<std::string> &config, const std::vector<std::string> &set_config,
	                                         const std::vector<std::string> &reset_config, bool reset_all_config);
	DUCKDB_API static std::string ConfigNameToSQL(std::string_view name);
	DUCKDB_API static std::string ConfigToSQL(std::string_view entry);
	DUCKDB_API static Identifier PathName(const std::vector<Identifier> &path);
	DUCKDB_API static bool IsValidCustomName(std::string_view name);
	DUCKDB_API static void CheckCustomName(const Identifier &name);
	DUCKDB_API static bool IsCustomName(const Identifier &name);
	DUCKDB_API static std::optional<SettingAccess> GetAccess(ClientContext &context, const Identifier &name);
	DUCKDB_API static void CheckValue(ClientContext &context, const Identifier &name, const Value &value);
	DUCKDB_API static bool MayChange(const RoleAccess &role, const SettingAccess &access, SetScope scope);
	DUCKDB_API static void CheckChange(const RoleAccess &role, const Identifier &name, const SettingAccess &access,
	                                   SetScope scope);
	DUCKDB_API static bool CanRead(const RoleAccess &role, const SettingAccess &access);
	DUCKDB_API static void CheckRead(ClientContext &context, const Identifier &name, const RoleAccess &role);
	DUCKDB_API static bool IsVisible(ClientContext &context, const RoleAccess &role, const Identifier &name);

private:
	static bool TryGetSettingInternal(const DatabaseInstance &db, idx_t setting_index, Value &result);
	static bool TryGetSettingInternal(const DBConfig &config, idx_t setting_index, Value &result);
	static bool TryGetSettingInternal(const ClientContext &context, idx_t setting_index, Value &result);

	static void SetSettingInternal(DBConfig &config, idx_t setting_index, SetScope scope, Value target_value);
	static void SetSettingInternal(ClientContext &context, idx_t setting_index, SetScope scope, Value target_value);
};

static constexpr idx_t SETTING_INDEX_BASE = __COUNTER__ + 1;

#define NEXT_SETTING_INDEX() __COUNTER__ - SETTING_INDEX_BASE

#include "iresearch/main/settings.gen.inc"

} // namespace duckdb
