#include "iresearch/parser/parsed_data/drop_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/function/macro_function.hpp"
#include "iresearch/parser/parsed_data/extra_drop_info.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

namespace duckdb {

DropInfo::DropInfo() : ParseInfo(TYPE), cascade(false) {
}

DropInfo::DropInfo(const DropInfo &info)
    : ParseInfo(info.info_type), RoutineReference(info), type(info.type), if_not_found(info.if_not_found),
      cascade(info.cascade), allow_drop_internal(info.allow_drop_internal), is_procedure(info.is_procedure),
      is_routine(info.is_routine), is_macro(info.is_macro), is_domain(info.is_domain), objects(info.objects),
      extra_drop_info(info.extra_drop_info ? info.extra_drop_info->Copy() : nullptr),
      qualified_name(info.qualified_name) {
}

std::unique_ptr<DropInfo> DropInfo::Copy() const {
	return std::make_unique<DropInfo>(*this);
}

static void ObjectToSQL(std::string *out, const ObjectReference &object) {
	absl::StrAppend(out, object.name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                object.has_func_args ? "(" : "",
	                object.has_func_args ? MacroFunction::ParameterTypesToString(object.func_parameters) : std::string(),
	                object.has_func_args ? ")" : "");
}

std::string DropInfo::ToString() const {
	if (type == CatalogType::PREPARED_STATEMENT) {
		if (extra_drop_info) {
			return absl::StrCat("DISCARD ", magic_enum::enum_name(extra_drop_info->Cast<ExtraDropDiscardInfo>().target),
			                    ";");
		}
		if (GetQualifiedName().Name().empty()) {
			return "DEALLOCATE ALL;";
		}
		return absl::StrCat("DEALLOCATE PREPARE ", SQLIdentifier::ToString(GetQualifiedName().Name()), ";");
	}
	const auto keyword = [&]() -> std::string_view {
		if (is_routine) {
			return "ROUTINE";
		}
		if (is_procedure) {
			return "PROCEDURE";
		}
		if (type == CatalogType::MACRO_ENTRY && !is_macro) {
			return "FUNCTION";
		}
		return ParseInfo::TypeToString(type);
	}();
	bool has_base_table = false;
	std::string base_table;
	if (type == CatalogType::TRIGGER_ENTRY && extra_drop_info) {
		auto &trigger_info = extra_drop_info->Cast<ExtraDropTriggerInfo>();
		if (trigger_info.base_table) {
			has_base_table = true;
			base_table = trigger_info.base_table->Cast<BaseTableRef>().ToString();
		}
	}
	std::string storage;
	if (type == CatalogType::SECRET_ENTRY && extra_drop_info) {
		// Preserve the `FROM <storage>` storage specifier so `DROP SECRET <name> FROM <storage>` round-trips.
		auto &secret_info = extra_drop_info->Cast<ExtraDropSecretInfo>();
		if (!secret_info.secret_storage.empty()) {
			storage = SQLIdentifier::ToString(secret_info.secret_storage);
		}
	}
	return absl::StrCat("DROP ", keyword, if_not_found == OnEntryNotFound::RETURN_NULL ? " IF EXISTS" : "", " ",
	                    absl::StrJoin(objects, ", ", ObjectToSQL), has_base_table ? " ON " : "", base_table,
	                    storage.empty() ? "" : " FROM ", storage, cascade ? " CASCADE" : "", ";");
}

} // namespace duckdb
