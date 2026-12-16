#include "iresearch/formats/copy_from.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/function/table/read_csv.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"

namespace duckdb {

namespace {

std::vector<std::unique_ptr<Expression>> BindDefaults(ClientContext &context, TableCatalogEntry &table,
                                            const std::vector<Identifier> &names) {
	auto binder = Binder::CreateTableBinder(context, table.ParentSchema(context));
	std::vector<std::unique_ptr<Expression>> defaults;
	defaults.reserve(names.size());
	for (auto &name : names) {
		auto &column = table.GetColumn(name);
		if (!column.HasDefaultValue()) {
			defaults.emplace_back();
			continue;
		}
		auto expr = column.DefaultValue().Copy();
		ConstantBinder default_binder(*binder, context, "DEFAULT value", ERRCODE_FEATURE_NOT_SUPPORTED);
		default_binder.target_type = column.Type();
		defaults.push_back(default_binder.Bind(expr));
	}
	return defaults;
}

void DuckDBDefaults(CopyInfo &info) {
	auto &options = info.options;
	options.try_emplace("allow_quoted_nulls", std::vector<Value> {Value::BOOLEAN(false)});
	if (info.is_format_auto_detected || options.contains("auto_detect")) {
		return;
	}
	bool delimiter_given = false;
	for (auto &option : options) {
		delimiter_given |= option.first.StartsWith("delim") || option.first.StartsWith("sep");
	}
	if (!delimiter_given) {
		options.emplace("delimiter", std::vector<Value> {Value(",")});
	}
	auto quote = options.try_emplace("quote", std::vector<Value> {Value("\"")}).first->second;
	options.try_emplace("escape", std::move(quote));
	options.try_emplace("comment", std::vector<Value> {Value("")});
	options.try_emplace("skip", std::vector<Value> {Value::BIGINT(0)});
	options.try_emplace("header", std::vector<Value> {Value::BOOLEAN(false)});
}

} // namespace

std::unique_ptr<FunctionData> PostgresCopyFromBind(ClientContext &context, CopyFromFunctionBindInput &input,
                                              std::vector<Identifier> &expected_names, std::vector<LogicalType> &expected_types,
                                              CopyFormat format, bool end_marker_stripped) {
	auto options = ParseCopyFormatOptions(format, true, input.info.options);
	input.tf.get_partition_data = nullptr;
	input.tf.order_preservation_type = OrderPreservationType::NO_ORDER;
	if (!options.foreign.empty() || (format == CopyFormat::CSV && input.info.is_format_auto_detected)) {
		auto info = input.info.Copy();
		DuckDBDefaults(*info);
		CopyFromFunctionBindInput duckdb_input(*info, input.tf, input.table);
		return TableFunctionMultiFileWrapper::MultiFileBindCopy(context, duckdb_input, expected_names, expected_types);
	}
	CheckCopyFormatOptions(options, true);
	auto rules = std::make_shared<CopyFromRules>();
	rules->table = input.info.GetQualifiedName().Name().GetIdentifierName();
	rules->names.reserve(expected_names.size());
	for (auto &name : expected_names) {
		rules->names.push_back(name.GetIdentifierName());
	}
	if (!options.force_not_null.names.empty() || !options.force_null.names.empty()) {
		const auto table_columns = input.table.GetColumns().GetColumnNames();
		for (const auto *columns : {&options.force_not_null, &options.force_null}) {
			for (const auto &name : columns->names) {
				if (!FindCopyColumn(table_columns, name, [](const std::string &column) -> const std::string & {
					     return column;
				     }).IsValid()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
					                ERR_MSG("column \"", name, "\" of relation \"", rules->table, "\" does not exist"));
				}
			}
		}
	}
	rules->force_not_null =
	    CopyColumnMask(options.force_not_null, expected_names, "FORCE_NOT_NULL", CopyDialectKind::PG_COPY);
	rules->force_null = CopyColumnMask(options.force_null, expected_names, "FORCE_NULL", CopyDialectKind::PG_COPY);
	if (options.has_default) {
		rules->defaults = BindDefaults(context, input.table, expected_names);
	}
	rules->options = std::move(options);
	rules->end_marker_stripped = end_marker_stripped;
	return TableFunctionMultiFileWrapper::MultiFileBindCopyRules(context, input, expected_names, expected_types,
	                                                             std::move(rules));
}

} // namespace duckdb
