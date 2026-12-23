#include "iresearch/catalog/permissions.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"

#include <absl/algorithm/container.h>
#include <magic_enum/magic_enum.hpp>

namespace duckdb {
namespace {

struct DuckDBSettingsBindData : public TableFunctionData {
	bool debug = false;
	bool deprecated = false;
};

std::unique_ptr<FunctionData> BindSettings(ClientContext &, TableFunctionBindInput &input) {
	const auto flag = [&](const char *name) {
		auto entry = input.named_parameters.find(name);
		if (entry == input.named_parameters.end()) {
			return false;
		}
		if (entry->second.IsNull()) {
			throw InvalidInputException("Cannot use NULL as argument for %s", name);
		}
		return BooleanValue::Get(entry->second);
	};
	auto result = std::make_unique<DuckDBSettingsBindData>();
	result->debug = flag("debug");
	result->deprecated = flag("deprecated");
	return result;
}

struct ListedSetting {
	Identifier name;
	Value value;
	std::string_view description;
	std::string_view input_type;
	std::string_view scope;
	std::vector<std::string_view> aliases;
};

constexpr std::tuple SETTING_COLUMNS {
    Col {"name", &ListedSetting::name},
    Col {"value", [](ClientContext &context, auto &row) { return Settings::FormatDisplayValue(context, row.value); },
         [] { return LogicalType(LogicalType::VARCHAR); }},
    Col {"description", &ListedSetting::description},
    Col {"input_type", &ListedSetting::input_type},
    Col {"scope", &ListedSetting::scope},
    Col {"aliases", &ListedSetting::aliases},
    Col {"typed_value",
         [](ClientContext &context, auto &row) { return row.value.CastAs(context, LogicalType::VARIANT()); },
         &LogicalType::VARIANT},
};

ListedRows<ListedSetting> ListSettings(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<DuckDBSettingsBindData>();
	AnyCaseNameMap<std::vector<std::string_view>> aliases;
	for (idx_t i = 0; i < DBConfig::GetAliasCount(); i++) {
		auto alias = DBConfig::GetAliasByIndex(i);
		aliases[alias->setting_name].emplace_back(alias->alias);
	}
	const auto &role = Role(context, input.bound_role);
	const auto visible = [&](std::string_view name) { return Settings::IsVisible(context, role, Identifier(name)); };
	std::vector<ListedSetting> rows;
	for (idx_t i = 0; i < DBConfig::GetOptionCount(); i++) {
		auto option = DBConfig::GetOptionByIndex(i);
		if (bind_data.debug != option->is_debug || bind_data.deprecated != option->is_deprecated ||
		    !visible(option->name)) {
			continue;
		}
		ListedSetting row {
		    .name = Identifier(option->name),
		    .value = Value(),
		    .description = option->description,
		    .input_type = option->parameter_type,
		};
		auto scope = option->set_global ? SettingScope::GLOBAL : SettingScope::LOCAL;
		if (option->get_setting) {
			row.value = option->get_setting(context);
		} else if (auto lookup = context.TryGetCurrentSetting(row.name, row.value)) {
			scope = lookup.GetScope();
		}
		row.scope = magic_enum::enum_name(scope);
		if (auto entry = aliases.find(option->name); entry != aliases.end()) {
			for (auto alias : entry->second) {
				if (visible(alias)) {
					rows.push_back(row);
					rows.back().name = Identifier(alias);
				}
			}
			row.aliases = std::move(entry->second);
		}
		rows.push_back(std::move(row));
	}
	absl::c_sort(rows, [](const ListedSetting &x, const ListedSetting &y) { return AnyCaseNameLess {}(x.name, y.name); });
	return rows;
}

} // namespace

void DuckDBSettingsFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = ListingFunction<SETTING_COLUMNS, ListSettings, BindSettings>("sdb_settings");
	function.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("debug", LogicalType::BOOLEAN).Add("deprecated", LogicalType::BOOLEAN);
	});
	set.AddFunction(std::move(function));
}

} // namespace duckdb
