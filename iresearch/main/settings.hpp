//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/settings.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/role_graph.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/common/enum_util.hpp"
#include "iresearch/common/enums/access_mode.hpp"
#include "iresearch/common/enums/arrow_format_version.hpp"
#include "iresearch/common/enums/cache_validation_mode.hpp"
#include "iresearch/common/enums/checkpoint_abort.hpp"
#include "iresearch/common/enums/compression_type.hpp"
#include "iresearch/common/enums/debug_order_verification.hpp"
#include "iresearch/common/enums/debug_progress_verification.hpp"
#include "iresearch/common/enums/debug_statement_verification.hpp"
#include "iresearch/common/enums/debug_vector_verification.hpp"
#include "iresearch/common/enums/dialect_compatibility_mode.hpp"
#include "iresearch/common/enums/file_sync_mode.hpp"
#include "iresearch/common/enums/filter_reorder.hpp"
#include "iresearch/common/enums/identifier_case_mode.hpp"
#include "iresearch/common/enums/integer_overflow_mode.hpp"
#include "iresearch/common/enums/lambda_syntax.hpp"
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/common/enums/output_type.hpp"
#include "iresearch/common/enums/regex_match_operator_semantics.hpp"
#include "iresearch/common/enums/show_behavior.hpp"
#include "iresearch/common/enums/storage_block_prefetch.hpp"
#include "iresearch/common/enums/table_function_identifier_conversion.hpp"
#include "iresearch/common/enums/thread_pin_mode.hpp"
#include "iresearch/common/enums/window_aggregation_mode.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/execution/physical_table_scan_enum.hpp"
#include "iresearch/parser/parsed_data/transaction_info.hpp"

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
	static typename std::enable_if<std::is_same<typename OP::RETURN_TYPE, string>::value, string>::type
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
	DUCKDB_API static void ResolveCurrentValues(ClientContext &context, vector<string> &config);
	static std::string_view ConfigKey(std::string_view entry) {
		return entry.substr(0, entry.find('='));
	}
	static std::string_view ConfigValue(std::string_view entry) {
		const auto separator = entry.find('=');
		return separator == std::string_view::npos ? std::string_view() : entry.substr(separator + 1);
	}
	DUCKDB_API static void ApplyConfigChange(vector<string> &config, const vector<string> &set_config,
	                                         const vector<string> &reset_config, bool reset_all_config);
	DUCKDB_API static string ConfigNameToSQL(std::string_view name);
	DUCKDB_API static string ConfigToSQL(std::string_view entry);
	DUCKDB_API static Identifier PathName(const vector<Identifier> &path);
	DUCKDB_API static bool IsValidCustomName(std::string_view name);
	DUCKDB_API static void CheckCustomName(const Identifier &name);
	DUCKDB_API static bool IsCustomName(const Identifier &name);
	DUCKDB_API static optional<SettingAccess> GetAccess(ClientContext &context, const Identifier &name);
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
