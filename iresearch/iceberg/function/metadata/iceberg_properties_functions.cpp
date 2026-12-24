#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/binder.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <string>

namespace duckdb {
namespace {

using IcebergProperties = case_insensitive_map_t<std::string>;

struct SchemaProperties {
	using Entry = IcebergSchemaEntry;
	static constexpr std::string_view KIND = "schema";

	static IcebergSchemaEntry &Lookup(CatalogEntryRetriever &retriever, const TableFunctionBindInput &input,
	                                  AclMode use) {
		auto name = input.inputs[0].ToString();
		auto &schema = *IcebergUtils::GetSchemaEntry(retriever, name, use);
		if (schema.catalog.GetCatalogType() != "iceberg") {
			throw InvalidInputException("Cannot call %s on non-iceberg schema",
			                            input.table_function.GetName().GetIdentifierName());
		}
		return schema.Cast<IcebergSchemaEntry>();
	}

	static void VerifyName(const std::string &, const std::string &) {
	}

	static idx_t Set(ClientContext &context, IcebergSchemaEntry &schema, const IcebergProperties &properties) {
		schema.LoadProperties(context);
		auto &pending = Pending(context, schema);
		for (auto &[name, value] : properties) {
			schema.schema_info.properties[name] = value;
			pending.removals.erase(name);
			pending.updates[name] = value;
		}
		return schema.schema_info.properties.size();
	}

	static idx_t Remove(ClientContext &context, IcebergSchemaEntry &schema, const std::vector<std::string> &names) {
		schema.LoadProperties(context);
		auto &pending = Pending(context, schema);
		for (auto &name : names) {
			schema.schema_info.properties.erase(name);
			pending.updates.erase(name);
			pending.removals.insert(name);
		}
		return schema.schema_info.properties.size();
	}

	static const IcebergProperties &Get(ClientContext &context, IcebergSchemaEntry &schema) {
		schema.LoadProperties(context);
		return schema.schema_info.properties;
	}

private:
	static SchemaPropertyUpdates &Pending(ClientContext &context, IcebergSchemaEntry &schema) {
		return IcebergTransaction::Get(context, schema.catalog).schema_property_updates[schema.GetSchemaKey()];
	}
};

struct TableProperties {
	using Entry = IcebergTableSchemaVersion;
	static constexpr std::string_view KIND = "table";

	static IcebergTableSchemaVersion &Lookup(CatalogEntryRetriever &retriever, const TableFunctionBindInput &input,
	                                         AclMode use) {
		auto name = input.inputs[0].ToString();
		if (QualifiedName::ParseComponents(name).size() == 1) {
			auto &fs = FileSystem::GetFileSystem(retriever.GetContext());
			if (fs.DirectoryExists(name) || fs.FileExists(name)) {
				throw InvalidInputException("Cannot call %s() on a file/directory",
				                            input.table_function.GetName().GetIdentifierName());
			}
		}
		return IcebergUtils::RequireIcebergTable(*IcebergUtils::GetTableEntry(retriever, name, use), input);
	}

	static void VerifyName(const std::string &name, const std::string &function_name) {
		//! Iceberg derives these from table state; stored as plain properties they are wrong or misleading for other
		//! engines
		static const case_insensitive_set_t RESERVED = {"format-version",
		                                                "uuid",
		                                                "snapshot-count",
		                                                "current-snapshot-id",
		                                                "current-snapshot-summary",
		                                                "current-snapshot-timestamp-ms",
		                                                "current-schema",
		                                                "default-partition-spec",
		                                                "default-sort-order"};
		if (!RESERVED.contains(name)) {
			return;
		}
		if (absl::EqualsIgnoreCase(name, "format-version")) {
			throw InvalidInputException("Cannot change 'format-version' with %s(), use ALTER TABLE ... SET "
			                            "('format-version' = ...) to upgrade the table",
			                            function_name);
		}
		throw InvalidInputException("'%s' is a reserved Iceberg table property and can't be changed with %s()", name,
		                            function_name);
	}

	static idx_t Set(ClientContext &context, IcebergTableSchemaVersion &table, const IcebergProperties &properties) {
		Update(context, table, [&](IcebergTransactionData &data) { data.TableSetProperties(properties); });
		return properties.size();
	}

	static idx_t Remove(ClientContext &context, IcebergTableSchemaVersion &table,
	                    const std::vector<std::string> &names) {
		Update(context, table, [&](IcebergTransactionData &data) { data.TableRemoveProperties(names); });
		return table.table_info.table_metadata.table_properties.size();
	}

	static const IcebergProperties &Get(ClientContext &context, IcebergTableSchemaVersion &table) {
		auto state =
		    IcebergTransaction::Get(context, table.catalog).GetLatestTableState(table.table_info.GetTableKey());
		const IcebergTable &latest = state ? state->GetInfo() : table.table_info;
		return latest.table_metadata.GetTableProperties();
	}

private:
	template <typename Change>
	static void Update(ClientContext &context, IcebergTableSchemaVersion &table, Change &&change) {
		auto &transaction = IcebergTransaction::Get(context, table.catalog);
		ApplyTableUpdate(table.table_info, transaction,
		                 [&](IcebergTable &updated) { change(updated.GetOrCreateTransactionData(transaction)); });
	}
};

template <typename Target>
struct IcebergPropertiesBindData : public TableFunctionData {
	explicit IcebergPropertiesBindData(typename Target::Entry &entry) : entry(entry) {
	}

	typename Target::Entry &entry;
	IcebergProperties properties;
	std::vector<std::string> removed;
};

struct IcebergPropertiesState : public GlobalTableFunctionState {
	static std::unique_ptr<GlobalTableFunctionState> Init(ClientContext &, TableFunctionInitInput &) {
		return std::make_unique<IcebergPropertiesState>();
	}

	std::vector<std::pair<std::string, std::string>> properties;
	idx_t offset = 0;
	bool started = false;
};

template <typename Target>
std::unique_ptr<IcebergPropertiesBindData<Target>> BindTarget(ClientContext &context, TableFunctionBindInput &input,
                                                              AclMode use) {
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	return std::make_unique<IcebergPropertiesBindData<Target>>(Target::Lookup(retriever, input, use));
}

template <typename Target>
std::unique_ptr<IcebergPropertiesBindData<Target>> BindChange(ClientContext &context, TableFunctionBindInput &input,
                                                              std::vector<LogicalType> &return_types,
                                                              std::vector<Identifier> &names) {
	auto result = BindTarget<Target>(context, input, AclMode::Own);
	// This mutates the catalog: declare the modification so the statement is treated as a write (e.g. so it
	// is rejected against a read-only transaction, and so catalog-version tracking observes the change).
	if (input.binder) {
		DatabaseModificationType modification;
		modification |= DatabaseModificationType::ALTER_TABLE;
		input.binder->GetStatementProperties().RegisterDBModify(result->entry.ParentCatalog(), context, modification);
	}
	return_types.push_back(LogicalType::BIGINT);
	names.emplace_back("Success");
	return result;
}

const Value &RequireNotNull(const Value &value, const TableFunctionBindInput &input) {
	if (value.IsNull()) {
		throw InvalidInputException("%s does not accept NULL properties",
		                            input.table_function.GetName().GetIdentifierName());
	}
	return value;
}

template <typename Target>
std::unique_ptr<FunctionData> BindSet(ClientContext &context, TableFunctionBindInput &input,
                                      std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto result = BindChange<Target>(context, input, return_types, names);
	const auto map = input.inputs[1].DefaultCastAs(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
	for (auto &property : MapValue::GetChildren(RequireNotNull(map, input))) {
		auto &name_and_value = StructValue::GetChildren(property);
		auto &name = StringValue::Get(name_and_value[0]);
		Target::VerifyName(name, input.table_function.GetName().GetIdentifierName());
		result->properties.emplace(name, StringValue::Get(RequireNotNull(name_and_value[1], input)));
	}
	return result;
}

template <typename Target>
std::unique_ptr<FunctionData> BindRemove(ClientContext &context, TableFunctionBindInput &input,
                                         std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto result = BindChange<Target>(context, input, return_types, names);
	for (auto &property : ListValue::GetChildren(RequireNotNull(input.inputs[1], input))) {
		auto &name = StringValue::Get(RequireNotNull(property, input));
		Target::VerifyName(name, input.table_function.GetName().GetIdentifierName());
		result->removed.push_back(name);
	}
	return result;
}

template <typename Target>
std::unique_ptr<FunctionData> BindList(ClientContext &context, TableFunctionBindInput &input,
                                       std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR};
	names = {"key", "value"};
	return BindTarget<Target>(context, input, AclMode::NoRights);
}

template <typename Target, auto CHANGE, auto CHANGED>
void RunChange(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergPropertiesBindData<Target>>();
	auto &state = data.global_state->Cast<IcebergPropertiesState>();
	if (std::exchange(state.started, true)) {
		output.SetChildCardinality(0);
		return;
	}
	// set success output, failure happens during transaction commit.
	FlatVector::GetDataMutable<int64_t>(output.data[0])[0] = CHANGE(context, bind_data.entry, bind_data.*CHANGED);
	output.SetChildCardinality(1);
}

template <typename Target>
void RunList(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<IcebergPropertiesState>();
	if (!std::exchange(state.started, true)) {
		auto &properties = Target::Get(context, data.bind_data->Cast<IcebergPropertiesBindData<Target>>().entry);
		state.properties.assign(properties.begin(), properties.end());
	}
	const auto count = std::min<idx_t>(state.properties.size() - state.offset, STANDARD_VECTOR_SIZE);
	auto names = FlatVector::GetDataMutable<string_t>(output.data[0]);
	auto values = FlatVector::GetDataMutable<string_t>(output.data[1]);
	for (idx_t row = 0; row < count; row++) {
		auto &[name, value] = state.properties[state.offset + row];
		names[row] = StringVector::AddString(output.data[0], name);
		values[row] = StringVector::AddString(output.data[1], value);
	}
	state.offset += count;
	output.SetChildCardinality(count);
}

template <typename Target>
TableFunctionSet PropertiesFunction(Identifier name, table_function_t run, table_function_bind_t bind,
                                    std::string_view changed = {}, LogicalType changed_type = LogicalType::INVALID) {
	FunctionSignature signature;
	signature.AddPositionalOnly(Identifier(absl::StrCat(Target::KIND, "_name")), LogicalType::VARCHAR);
	if (!changed.empty()) {
		signature.AddPositionalOnly(Identifier(changed), std::move(changed_type));
	}
	TableFunctionSet functions(std::move(name));
	functions.AddFunction(TableFunction(std::move(signature), run, bind, IcebergPropertiesState::Init));
	return functions;
}

template <typename Target>
TableFunctionSet ListFunction(Identifier name) {
	return PropertiesFunction<Target>(std::move(name), RunList<Target>, BindList<Target>);
}

template <typename Target>
TableFunctionSet SetFunction(Identifier name) {
	return PropertiesFunction<Target>(std::move(name),
	                                  RunChange<Target, Target::Set, &IcebergPropertiesBindData<Target>::properties>,
	                                  BindSet<Target>, "properties", LogicalType::ANY);
}

template <typename Target>
TableFunctionSet RemoveFunction(Identifier name) {
	return PropertiesFunction<Target>(std::move(name),
	                                  RunChange<Target, Target::Remove, &IcebergPropertiesBindData<Target>::removed>,
	                                  BindRemove<Target>, "property_names", LogicalType::LIST(LogicalType::VARCHAR));
}

} // namespace

void IcebergFunctions::AddPropertiesFunctions(std::vector<TableFunctionSet> &functions) {
	functions.push_back(ListFunction<TableProperties>("iceberg_table_properties"));
	functions.push_back(SetFunction<TableProperties>("set_iceberg_table_properties"));
	functions.push_back(RemoveFunction<TableProperties>("remove_iceberg_table_properties"));
	functions.push_back(ListFunction<SchemaProperties>("iceberg_schema_properties"));
	functions.push_back(SetFunction<SchemaProperties>("set_iceberg_schema_properties"));
	functions.push_back(RemoveFunction<SchemaProperties>("remove_iceberg_schema_properties"));
}

} // namespace duckdb
