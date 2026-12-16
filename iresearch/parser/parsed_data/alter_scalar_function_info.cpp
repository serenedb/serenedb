#include "iresearch/parser/parsed_data/alter_scalar_function_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/function/macro_function.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/parsed_data/create_scalar_function_info.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// AlterScalarFunctionInfo
//===--------------------------------------------------------------------===//
AlterScalarFunctionInfo::AlterScalarFunctionInfo(AlterScalarFunctionType type)
    : AlterInfo(AlterType::ALTER_SCALAR_FUNCTION), alter_scalar_function_type(type) {
}

AlterScalarFunctionInfo::AlterScalarFunctionInfo(AlterScalarFunctionType type, const AlterEntryData &data)
    : AlterInfo(AlterType::ALTER_SCALAR_FUNCTION, data.GetQualifiedName(), data.if_not_found),
      alter_scalar_function_type(type) {
}
AlterScalarFunctionInfo::~AlterScalarFunctionInfo() {
}

CatalogType AlterScalarFunctionInfo::GetCatalogType() const {
	return CatalogType::SCALAR_FUNCTION_ENTRY;
}

std::unique_ptr<AlterInfo> RenameScalarFunctionInfo::Copy() const {
	auto result = std::make_unique<RenameScalarFunctionInfo>(GetAlterEntryData(), new_name);
	static_cast<RoutineReference &>(*result) = *this;
	return std::move(result);
}

std::string RenameScalarFunctionInfo::ToString() const {
	const auto args = has_func_args ? MacroFunction::ParameterTypesToString(func_parameters) : std::string();
	return absl::StrCat("ALTER ", ParseInfo::RoutineKeyword(include_functions, include_procedures), " ",
	                    if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    has_func_args ? "(" : "", args, has_func_args ? ")" : "", " RENAME TO ",
	                    SQLIdentifier::ToString(new_name), ";");
}

AlterFunctionAttributesInfo::AlterFunctionAttributesInfo()
    : AlterScalarFunctionInfo(AlterScalarFunctionType::SET_FUNCTION_ATTRIBUTES) {
}

AlterFunctionAttributesInfo::AlterFunctionAttributesInfo(const AlterEntryData &data)
    : AlterScalarFunctionInfo(AlterScalarFunctionType::SET_FUNCTION_ATTRIBUTES, data) {
}

std::unique_ptr<AlterInfo> AlterFunctionAttributesInfo::Copy() const {
	auto result = std::make_unique<AlterFunctionAttributesInfo>(GetAlterEntryData());
	static_cast<RoutineReference &>(*result) = *this;
	result->set_security = set_security;
	result->security_definer = security_definer;
	result->set_stability = set_stability;
	result->stability = stability;
	result->set_strict = set_strict;
	result->strict = strict;
	result->replace_config = replace_config;
	result->config = config;
	return std::move(result);
}

std::string AlterFunctionAttributesInfo::ToString() const {
	const auto args = has_func_args ? MacroFunction::ParameterTypesToString(func_parameters) : std::string();
	std::string_view security;
	if (set_security) {
		security = security_definer ? " SECURITY DEFINER" : " SECURITY INVOKER";
	}
	std::string_view volatility;
	if (set_stability) {
		volatility = stability == FunctionStability::CONSISTENT                ? " IMMUTABLE"
		             : stability == FunctionStability::CONSISTENT_WITHIN_QUERY ? " STABLE"
		                                                                       : " VOLATILE";
	}
	std::string_view null_input;
	if (set_strict) {
		null_input = strict ? " STRICT" : " CALLED ON NULL INPUT";
	}
	auto settings = absl::StrJoin(config, "", [](std::string *out, const std::string &entry) {
		absl::StrAppend(out, " SET ", Settings::ConfigToSQL(entry));
	});
	return absl::StrCat("ALTER ", ParseInfo::RoutineKeyword(include_functions, include_procedures), " ",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    has_func_args ? "(" : "", args, has_func_args ? ")" : "", security, volatility, null_input,
	                    replace_config && config.empty() ? " RESET ALL" : "", settings, ";");
}

//===--------------------------------------------------------------------===//
// AddScalarFunctionOverloadInfo
//===--------------------------------------------------------------------===//
AddScalarFunctionOverloadInfo::AddScalarFunctionOverloadInfo(const AlterEntryData &data,
                                                             std::unique_ptr<CreateScalarFunctionInfo> new_overloads_p)
    : AlterScalarFunctionInfo(AlterScalarFunctionType::ADD_FUNCTION_OVERLOADS, data),
      new_overloads(std::move(new_overloads_p)) {
	this->allow_internal = true;
}

AddScalarFunctionOverloadInfo::~AddScalarFunctionOverloadInfo() {
}

std::unique_ptr<AlterInfo> AddScalarFunctionOverloadInfo::Copy() const {
	return std::make_unique<AddScalarFunctionOverloadInfo>(
	    GetAlterEntryData(), irs::utils::downCast<CreateScalarFunctionInfo>(new_overloads->Copy()));
}

std::string AddScalarFunctionOverloadInfo::ToString() const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("NOT PARSABLE CURRENTLY"));
}

} // namespace duckdb
