////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"

namespace duckdb {

template <typename Entry>
struct ListedEntry {
	SchemaCatalogEntry &schema;
	Entry &entry;
};

namespace listed {

inline constexpr auto DATABASE_NAME = [](auto &row) -> auto & { return row.schema.catalog.GetName(); };
inline constexpr auto DATABASE_OID = [](auto &row) { return row.schema.catalog.GetOid(); };
inline constexpr auto SCHEMA_NAME = [](auto &row) -> auto & { return row.schema.name; };
inline constexpr auto SCHEMA_OID = [](auto &row) { return row.schema.oid; };
inline constexpr auto NAME = [](auto &row) -> auto & { return row.entry.name; };
inline constexpr auto OID = [](auto &row) { return row.entry.oid; };
inline constexpr auto COMMENT = [](auto &row) { return TextOf(row.entry.comment); };
inline constexpr auto TAGS = [](auto &row) -> auto & { return row.entry.tags; };
inline constexpr auto INTERNAL = [](auto &row) { return row.entry.internal; };
inline constexpr auto TEMPORARY = [](auto &row) { return row.entry.temporary; };
inline constexpr auto SQL = [](ClientContext &context, auto &row) {
	return row.entry.ToSQL(row.schema.catalog.GetCatalogTransaction(context));
};

} // namespace listed

inline auto ListedSchemas(ClientContext &context, const TableFunctionInitInput &input,
                          std::initializer_list<CatalogType> types) {
	auto &bind_data = input.bind_data->Cast<DuckDBSystemIncludeHiddenBindData>();
	return Catalog::GetAllSchemas(CatalogEntryRetriever(NoCheck, context), bind_data.include_hidden,
	                              bind_data.DatabaseFilter(context), types);
}

template <typename Entry>
void ScanListed(ClientContext &context, SchemaCatalogEntry &schema, std::invocable<Entry &> auto &&callback) {
	Catalog::ScanListedEntries(CatalogEntryRetriever(NoCheck, context), schema, Entry::Type, [&](CatalogEntry &entry) {
		if (entry.type == Entry::Type) {
			callback(entry.Cast<Entry>());
		}
	});
}

template <typename Entry>
ListedRows<ListedEntry<Entry>> ListEntries(ClientContext &context, TableFunctionInitInput &input) {
	std::vector<ListedEntry<Entry>> rows;
	for (SchemaCatalogEntry &schema : ListedSchemas(context, input, {Entry::Type})) {
		ScanListed<Entry>(context, schema, [&](Entry &entry) { rows.emplace_back(schema, entry); });
	}
	return rows;
}

auto ListedParameters(const FunctionSignature &signature, auto get) {
	return signature.GetParameters() |
	       std::views::filter([](const FunctionParameter &parameter) { return !parameter.IsVariadic(); }) |
	       std::views::transform(get);
}

inline std::optional<std::string> ListedVariadicType(const FunctionSignature &signature) {
	auto variadic = signature.GetArgs();
	if (!variadic) {
		variadic = signature.GetKwargs();
	}
	return variadic ? std::optional {variadic->GetType().ToString()} : std::nullopt;
}

template <const auto &COLUMNS, auto List>
TableFunction CatalogListing(Identifier name) {
	auto function = ListingFunction<COLUMNS, List, DuckDBSystemIncludeHiddenBindData::Bind>(std::move(name));
	function.pushdown_complex_filter = DuckDBSystemIncludeHiddenBindData::PushdownDatabaseFilters;
	function.GetSignature().AddKeywordOnly("include_hidden", LogicalType::BOOLEAN, Value::BOOLEAN(false));
	function.required_capability = RoleCapability::Superuser;
	return function;
}

} // namespace duckdb
