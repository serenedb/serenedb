#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/function/partition_stats.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/hive_partitioning.hpp"
#include "iresearch/formats/copy_options.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/common/multi_file/multi_file_column_mapper.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/multi_file/multi_file_function.hpp"
#include "iresearch/common/multi_file/union_by_name.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

constexpr column_t MultiFileReader::COLUMN_IDENTIFIER_FILENAME;
constexpr column_t MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER;
constexpr column_t MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX;
constexpr int32_t MultiFileReader::ORDINAL_FIELD_ID;
constexpr int32_t MultiFileReader::FILENAME_FIELD_ID;
constexpr int32_t MultiFileReader::ROW_ID_FIELD_ID;
constexpr int32_t MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID;

MultiFileReaderGlobalState::~MultiFileReaderGlobalState() {
}

MultiFileReader::~MultiFileReader() {
}

std::unique_ptr<MultiFileReader> MultiFileReader::Create(const BoundTableFunction &table_function) {
	std::unique_ptr<MultiFileReader> res;
	if (table_function.get_multi_file_reader) {
		res = table_function.get_multi_file_reader(table_function);
		res->function_name = table_function.GetName();
	} else {
		res = std::make_unique<MultiFileReader>();
		res->function_name = table_function.GetName();
	}
	return res;
}

std::unique_ptr<MultiFileReader> MultiFileReader::Copy() const {
	return CreateDefault(function_name.GetIdentifierName());
}

MultiFileBindData::~MultiFileBindData() {
}

std::unique_ptr<FunctionData> MultiFileBindData::Copy() const {
	auto result = std::make_unique<MultiFileBindData>();
	if (bind_data) {
		result->bind_data = irs::utils::downCast<TableFunctionData>(bind_data->Copy());
	}
	result->file_list = file_list->Copy();
	result->multi_file_reader = multi_file_reader->Copy();
	result->interface = interface->Copy();
	result->columns = columns;
	result->reader_bind = reader_bind;
	result->file_options = file_options;
	result->types = types;
	result->names = names;
	result->virtual_columns = virtual_columns;
	result->table_columns = table_columns;
	result->statistics_reader = initial_reader ? std::weak_ptr<BaseFileReader>(initial_reader) : statistics_reader;
	result->statistics_union_readers = statistics_union_readers;
	if (!union_readers.empty()) {
		result->statistics_union_readers.assign(union_readers.begin(), union_readers.end());
	}
	result->scan_order = scan_order;
	result->partitions_to_scan = partitions_to_scan;
	return std::move(result);
}

std::unique_ptr<MultiFileReader> MultiFileReader::CreateDefault(const std::string &function_name) {
	auto res = std::make_unique<MultiFileReader>();
	res->function_name = Identifier(function_name);
	return res;
}

void MultiFileReader::AddParameters(TableFunction &table_function, MultiFileParameters which) {
	auto add_options = [&](TypedKwargs &options) {
		if (which == MultiFileParameters::ALL) {
			// "filename" is a boolean, or the name of the column to hold the file name
			options.Add("filename", LogicalType::ANY)
			    .Add("hive_partitioning", LogicalType::BOOLEAN)
			    .Add("union_by_name", LogicalType::BOOLEAN)
			    .Add("hive_types", LogicalType::ANY)
			    .Add("hive_types_autocast", LogicalType::BOOLEAN)
			    .Add("schema", LogicalTypeId::ANY)
			    .Add("file_row_number", LogicalType::BOOLEAN);
		}
		options.Add("allow_empty", LogicalType::BOOLEAN);
	};
	// a reader can declare its own options before or after these
	auto &signature = table_function.GetSignature();
	if (signature.GetTypedKwargs()) {
		signature.ExtendTypedKwargs(add_options);
	} else {
		signature.WithTypedKwargs("options", add_options);
	}
}

OpenFileInfo MultiFileReader::ParseFileEntry(const Value &input) {
	if (input.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG(SQLQuotedIdentifier::ToString(function_name), " reader cannot take NULL input as parameter"));
	}
	if (input.type().id() == LogicalTypeId::VARCHAR) {
		return OpenFileInfo(StringValue::Get(input));
	}
	if (input.type().id() == LogicalTypeId::VARIANT) {
		// a VARIANT lets every file carry its own set of open options - unpack it to its logical value
		// a variant never unpacks to another variant, so this recurses at most once
		return ParseFileEntry(VariantValue::GetValue(input));
	}
	if (input.type().id() != LogicalTypeId::STRUCT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
		                ERR_MSG(SQLQuotedIdentifier::ToString(function_name),
		                        " reader can only take a list of strings, structs or variants as a parameter"));
	}
	// a file specified as a struct holds the path in the "filename" field - every other field is an open option
	auto &child_types = StructType::GetChildTypes(input.type());
	auto &children = StructValue::GetChildren(input);
	OpenFileInfo result;
	auto extended_info = std::make_shared<ExtendedOpenFileInfo>();
	bool found_path = false;
	for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
		auto &name = child_types[child_idx].first;
		auto &child = children[child_idx];
		if (name == MultiFileReader::FILE_PATH_FIELD) {
			if (child.IsNull() || child.type().id() != LogicalTypeId::VARCHAR) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG(SQLQuotedIdentifier::ToString(function_name), " reader requires the \"",
				                        MultiFileReader::FILE_PATH_FIELD,
				                        "\" field of a file struct to be a non-NULL VARCHAR"));
			}
			result.path = StringValue::Get(child);
			found_path = true;
			continue;
		}
		if (child.IsNull()) {
			// a NULL option is an option that was not specified - a list of structs is typed by unifying the
			// structs of its entries, which fills the options an entry did not specify with NULL
			continue;
		}
		extended_info->options[name.GetIdentifierName()] = child;
	}
	if (!found_path) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG(SQLQuotedIdentifier::ToString(function_name),
		                        " reader requires a file struct to have a \"", MultiFileReader::FILE_PATH_FIELD,
		                        "\" field holding the path of the file"));
	}
	result.extended_info = std::move(extended_info);
	return result;
}

std::vector<OpenFileInfo> MultiFileReader::ParseFileList(const Value &input) {
	if (input.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG(SQLQuotedIdentifier::ToString(function_name), " cannot take NULL list as parameter"));
	}
	if (input.type().id() != LogicalTypeId::LIST) {
		return {ParseFileEntry(input)};
	}
	std::vector<OpenFileInfo> files;
	for (auto &val : ListValue::GetChildren(input)) {
		files.push_back(ParseFileEntry(val));
	}
	return files;
}

std::shared_ptr<MultiFileList> MultiFileReader::CreateFileList(ClientContext &context, const std::vector<std::string> &paths,
                                                          const FileGlobInput &glob_input) {
	auto res = std::make_unique<GlobMultiFileList>(context, paths, glob_input);
	if (res->GetExpandResult() == FileExpandResult::NO_FILES && !glob_input.AllowsEmpty()) {
		throw IOException("%s needs at least one file to read", function_name);
	}
	return std::move(res);
}

std::shared_ptr<MultiFileList> MultiFileReader::CreateFileList(ClientContext &context, std::vector<OpenFileInfo> files,
                                                          const FileGlobInput &glob_input) {
	bool has_open_options = false;
	for (auto &file : files) {
		if (file.extended_info) {
			has_open_options = true;
			break;
		}
	}
	if (!has_open_options) {
		// no per-file open options - dispatch to the path based method so any overrides of it are used
		std::vector<std::string> paths;
		paths.reserve(files.size());
		for (auto &file : files) {
			paths.push_back(std::move(file.path));
		}
		return CreateFileList(context, paths, glob_input);
	}
	auto res = std::make_unique<GlobMultiFileList>(context, std::move(files), glob_input);
	if (res->GetExpandResult() == FileExpandResult::NO_FILES && !glob_input.AllowsEmpty()) {
		throw IOException("%s needs at least one file to read", function_name);
	}
	return std::move(res);
}

std::shared_ptr<MultiFileList> MultiFileReader::CreateFileList(ClientContext &context, const Value &input,
                                                          const FileGlobInput &glob_input) {
	return CreateFileList(context, ParseFileList(input), glob_input);
}

static void VerifySchemaDefinitionType(const LogicalType &definition_type, bool is_root) {
	if (definition_type.id() != LogicalTypeId::STRUCT) {
		if (is_root) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects a STRUCT as the value type of the map"));
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("'schema' 'children' expects a STRUCT as the value type of the map, not ",
		                        definition_type.ToString()));
	}
	auto &fields = StructType::GetChildTypes(definition_type);
	if (fields.size() != 3 && fields.size() != 4) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects the STRUCT to have 3 or 4 fields, 'name', 'type', 'default_value' and optionally 'children', not ", fields.size()));
	}
	if (fields[0].first != "name") {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects the first field of the struct to be called 'name'"));
	}
	if (fields[0].second.id() != LogicalTypeId::VARCHAR) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects the 'name' field to be of type VARCHAR, not ", magic_enum::enum_name(fields[0].second.id())));
	}
	if (fields[1].first != "type") {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects the second field of the struct to be called 'type'"));
	}
	if (fields[1].second.id() != LogicalTypeId::VARCHAR) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects the 'type' field to be of type VARCHAR, not ", magic_enum::enum_name(fields[1].second.id())));
	}
	if (fields[2].first != "default_value") {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects the third field of the struct to be called 'default_value'"));
	}
	if (fields.size() == 4 && fields[3].first != "children") {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects the fourth field of the struct to be called 'children'"));
	}
}

static void VerifySchemaChildType(const MultiFileColumnDefinition &column, const MultiFileColumnDefinition &child,
                                  const std::string &expected_name, const LogicalType &expected_type) {
	auto &child_name = child.name.GetIdentifierName();
	const bool name_equivalent = child_name == expected_name;
	const bool type_equivalent = child.type == expected_type;
	if (name_equivalent && type_equivalent) {
		return;
	}
	std::string error;
	if (type_equivalent) {
		error = absl::StrCat("name \"", expected_name, "\" (got \"", child_name, "\")");
	} else if (name_equivalent) {
		error = absl::StrCat("name \"", expected_name, "\" to have type \"", expected_type.ToString(), "\" (got \"",
		                     child.type.ToString(), "\")");
	} else {
		error = absl::StrCat("name \"", expected_name, "\" (got \"", child_name, "\") and type \"",
		                     expected_type.ToString(), "\" (got \"", child.type.ToString(), "\")");
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
	                ERR_MSG("'schema' column \"", column.name.GetIdentifierName(), "\" expects a child with ", error));
}

static void VerifySchemaChildren(const MultiFileColumnDefinition &column) {
	auto &column_name = column.name.GetIdentifierName();
	switch (column.type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
		break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("'schema' column \"", column_name, "\" of type ", column.type.ToString(),
		                        " cannot define nested children"));
	}
	auto expected_children = LogicalType::GetNamedChildTypes(column.type);
	if (column.children.size() != expected_children.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("'schema' column \"", column_name, "\" of type ", column.type.ToString(), " expects ",
		                        expected_children.size(), " child definitions, not ", column.children.size()));
	}
	for (idx_t i = 0; i < expected_children.size(); i++) {
		VerifySchemaChildType(column, column.children[i], expected_children[i].first.GetIdentifierName(),
		                      expected_children[i].second);
	}
}

static std::vector<MultiFileColumnDefinition> ParseSchemaMap(ClientContext &context, const Value &schema_value,
                                                        const LogicalType &root_key_type, bool is_root);

static MultiFileColumnDefinition ParseSchemaDefinition(ClientContext &context, const Value &column_value,
                                                       const LogicalType &root_key_type) {
	auto &map_entry = StructValue::GetChildren(column_value);
	const auto &column_def = map_entry[1];
	if (column_def.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("'schema' definition cannot be NULL"));
	}
	VerifySchemaDefinitionType(column_def.type(), false);

	const auto &children = StructValue::GetChildren(column_def);
	auto type = TransformStringToLogicalType(StringValue::Get(children[1]), context);
	MultiFileColumnDefinition result(StringValue::Get(children[0]), type);
	result.identifier = map_entry[0];
	std::string error_message;
	auto default_value = children[2].TryCastAs(context, result.type, &error_message);
	if (!default_value) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Unable to cast 'schema' default_value \"", children[2].ToString(), "\" to ",
		                        result.type.ToString()));
	}
	result.default_expression = ConstantExpression::FromValue(*default_value);
	if (children.size() > 3 && !children[3].IsNull()) {
		result.children = ParseSchemaMap(context, children[3], root_key_type, false);
		VerifySchemaChildren(result);
	}
	return result;
}

static std::vector<MultiFileColumnDefinition> ParseSchemaMap(ClientContext &context, const Value &schema_value,
                                                        const LogicalType &root_key_type, bool is_root) {
	if (schema_value.type().id() != LogicalTypeId::MAP) {
		if (is_root) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects a value of type MAP, not ", magic_enum::enum_name(schema_value.type().id())));
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("'schema' 'children' expects a value of type MAP, not ",
		                        magic_enum::enum_name(schema_value.type().id())));
	}
	auto &map_type = schema_value.type();
	auto &key_type = MapType::KeyType(map_type);
	auto &value_type = MapType::ValueType(map_type);
	VerifySchemaDefinitionType(value_type, is_root);
	if (is_root) {
		if (key_type.id() != LogicalTypeId::INTEGER && key_type.id() != LogicalTypeId::VARCHAR) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects the value type of the map to be either INTEGER or VARCHAR, not ", magic_enum::enum_name(key_type.id())));
		}
	} else if (key_type != root_key_type) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("'schema' 'children' key type must match the root schema key type ",
		                        root_key_type.ToString(), ", not ", key_type.ToString()));
	}

	auto &entries = ListValue::GetChildren(schema_value);
	std::vector<MultiFileColumnDefinition> result;
	result.reserve(entries.size());
	for (auto &entry : entries) {
		result.push_back(ParseSchemaDefinition(context, entry, root_key_type));
	}
	return result;
}

std::vector<MultiFileColumnDefinition> MultiFileReader::ParseSchemaOption(ClientContext &context,
                                                                     const Value &schema_value) {
	if (schema_value.type().id() != LogicalTypeId::MAP) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' expects a value of type MAP, not ", magic_enum::enum_name(schema_value.type().id())));
	}
	return ParseSchemaMap(context, schema_value, MapType::KeyType(schema_value.type()), true);
}

bool MultiFileReader::ParseCopyOption(const Identifier &key, const std::vector<Value> &values, MultiFileOptions &options) {
	if (key != "file_row_number") {
		return false;
	}
	options.file_row_number = CopyOptionBool(values, key);
	return true;
}

bool MultiFileReader::ParseOption(const Identifier &key, const Value &val, MultiFileOptions &options,
                                  ClientContext &context) {
	if (key == "filename") {
		if (val.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("Cannot use NULL as argument for ", SQLQuotedIdentifier::ToString(key)));
		}
		if (val.type() == LogicalType::VARCHAR) {
			// If not, we interpret it as the name of the column containing the filename
			options.filename = true;
			options.filename_column = StringValue::Get(val);
		} else {
			std::string error_message;
			auto boolean_value = val.DefaultTryCastAs(LogicalType::BOOLEAN, &error_message);
			if (boolean_value) {
				// If the argument can be cast to boolean, we just interpret it as a boolean
				options.filename = BooleanValue::Get(*boolean_value);
			}
		}
	} else if (key == "hive_partitioning") {
		if (val.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("Cannot use NULL as argument for ", SQLQuotedIdentifier::ToString(key)));
		}
		options.hive_partitioning = BooleanValue::Get(val);
		options.auto_detect_hive_partitioning = false;
	} else if (key == "union_by_name") {
		if (val.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("Cannot use NULL as argument for ", SQLQuotedIdentifier::ToString(key)));
		}
		options.union_by_name = BooleanValue::Get(val);
	} else if (key == "allow_empty") {
		if (val.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("Cannot use NULL as argument for ", SQLQuotedIdentifier::ToString(key)));
		}
		options.allow_empty = BooleanValue::Get(val);
	} else if (key == "maximum_sample_files") {
		options.SetMaximumSampleFiles(key, val);
	} else if (key == "hive_types_autocast" || key == "hive_type_autocast") {
		if (val.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("Cannot use NULL as argument for ", SQLQuotedIdentifier::ToString(key)));
		}
		options.hive_types_autocast = BooleanValue::Get(val);
	} else if (key == "hive_types" || key == "hive_type") {
		if (val.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("Cannot use NULL as argument for ", SQLQuotedIdentifier::ToString(key)));
		}
		if (val.type().id() != LogicalTypeId::STRUCT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'hive_types' only accepts a STRUCT('name':VARCHAR, ...), but '", val.type().ToString(), "' was provided"));
		}
		// verify that all the children of the struct value are VARCHAR
		auto &children = StructValue::GetChildren(val);
		for (idx_t i = 0; i < children.size(); i++) {
			const Value &child = children[i];
			if (child.type().id() != LogicalType::VARCHAR) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("hive_types: ", SQLQuotedIdentifier::ToString(StructType::GetChildName(val.type(), i)), " must be a VARCHAR, instead: '", child.type().ToString(), "' was provided"));
			}
			// for every child of the struct, get the logical type
			LogicalType transformed_type = TransformStringToLogicalType(child.ToString(), context);
			const std::string &name = StructType::GetChildName(val.type(), i).GetIdentifierName();
			options.hive_types_schema[name] = transformed_type;
		}
		D_ASSERT(!options.hive_types_schema.empty());
	} else if (key == "schema") {
		options.schema = ParseSchemaOption(context, val);
		if (options.schema.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("'schema' cannot be empty"));
		}
		options.auto_detect_hive_partitioning = false;
	} else if (key == "file_row_number") {
		if (val.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("Cannot use NULL as argument for ", SQLQuotedIdentifier::ToString(key)));
		}
		options.file_row_number = BooleanValue::Get(val);
	} else {
		return false;
	}
	return true;
}

std::unique_ptr<MultiFileList> MultiFileReader::ComplexFilterPushdown(ClientContext &context, MultiFileList &files,
                                                                 const MultiFileOptions &options,
                                                                 MultiFilePushdownInfo &info,
                                                                 std::vector<std::unique_ptr<Expression>> &filters) {
	return files.ComplexFilterPushdown(context, options, info, filters);
}

MultiFileDynamicPushdownInfo::MultiFileDynamicPushdownInfo(ClientContext &context, const MultiFileOptions &options,
                                                           const std::vector<Identifier> &column_names,
                                                           const std::vector<LogicalType> &column_types,
                                                           const std::vector<ColumnIndex> &column_indexes,
                                                           TableFilterSet &filters)
    : context(context), options(options), column_names(column_names), column_types(column_types),
      column_indexes(column_indexes), filters(filters) {
	for (auto &column_id : column_indexes) {
		column_ids.push_back(column_id.GetPrimaryIndex());
	}
}

std::unique_ptr<MultiFileList> MultiFileReader::DynamicFilterPushdown(const MultiFileList &files,
                                                                 MultiFileDynamicPushdownInfo &pushdown_info) {
	return files.DynamicFilterPushdown(pushdown_info);
}

bool MultiFileReader::Bind(MultiFileOptions &options, MultiFileList &files, std::vector<LogicalType> &return_types,
                           std::vector<Identifier> &names, MultiFileReaderBindData &bind_data) {
	if (options.schema.empty()) {
		// the default MultiFileReader has no schema information of its own - the files have to be bound
		return false;
	}
	if (options.union_by_name || options.hive_partitioning) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("'schema' cannot be combined with union_by_name=true or hive_partitioning=true"));
	}
	// the files are mapped onto the schema by field id when its columns are identified by INTEGER, by name otherwise
	const bool by_field_id = options.schema[0].identifier.type().id() == LogicalTypeId::INTEGER;
	for (auto &column : options.schema) {
		names.push_back(column.name);
		return_types.push_back(column.type);
		bind_data.schema.push_back(column);
	}
	bind_data.mapping = by_field_id ? MultiFileColumnMappingMode::BY_FIELD_ID : MultiFileColumnMappingMode::BY_NAME;
	return true;
}

void MultiFileReader::BindOptions(MultiFileOptions &options, MultiFileList &files, std::vector<LogicalType> &return_types,
                                  std::vector<Identifier> &names, MultiFileReaderBindData &bind_data) {
	// Add the file_row_number column - it is read from the row number virtual column of the reader
	if (options.file_row_number) {
		if (StringUtil::CIFind(names, "file_row_number") != DConstants::INVALID_INDEX) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
			                ERR_MSG("Option file_row_number adds column \"file_row_number\", but a column with this "
			                        "name is also in the file"));
		}
		bind_data.file_row_number_idx = names.size();
		return_types.emplace_back(LogicalType::BIGINT);
		names.emplace_back("file_row_number");
	}

	// Add generated constant column for filename
	if (options.filename) {
		if (absl::c_linear_search(names, options.filename_column)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
			                ERR_MSG("Option filename adds column \"", options.filename_column,
			                        "\", but a column with this name is also in the file. Try setting a different name: "
			                        "filename='<filename column name>'"));
		}
		bind_data.filename_idx = names.size();
		return_types.emplace_back(LogicalType::VARCHAR);
		names.emplace_back(options.filename_column);
	}

	// Add generated constant columns from hive partitioning scheme
	if (options.hive_partitioning) {
		D_ASSERT(files.GetExpandResult() != FileExpandResult::NO_FILES);
		auto partitions = HivePartitioning::Parse(files.GetFirstFile().path);
		// verify that all files have the same hive partitioning scheme
		for (const auto &file : files.Files()) {
			auto file_partitions = HivePartitioning::Parse(file.path);
			for (auto &part_info : partitions) {
				if (file_partitions.find(part_info.first) == file_partitions.end()) {
					if (options.auto_detect_hive_partitioning == true) {
						THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
						                ERR_MSG("Hive partition mismatch between file \"", files.GetFirstFile().path,
						                        "\" and \"", file.path, "\": key \"", part_info.first,
						                        "\" not found(hive "
						                        "partitioning was autodetected)"));
					}
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
					                ERR_MSG("Hive partition mismatch between file \"", files.GetFirstFile().path,
					                        "\" and \"", file.path, "\": key \"", part_info.first, "\" not found"));
				}
			}
			if (partitions.size() != file_partitions.size()) {
				if (options.auto_detect_hive_partitioning == true) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
					                ERR_MSG("Hive partition mismatch between file \"", files.GetFirstFile().path,
					                        "\" and \"", file.path, "\"(hive partitioning was autodetected)"));
				}
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
				                ERR_MSG("Hive partition mismatch between file \"", files.GetFirstFile().path, "\" and \"",
				                        file.path, "\""));
			}
		}

		if (!options.hive_types_schema.empty()) {
			// verify that all hive_types are existing partitions
			options.VerifyHiveTypesArePartitions(partitions);
		}

		for (auto &part : partitions) {
			idx_t hive_partitioning_index;
			auto lookup = absl::c_find_if(names, [&](const Identifier &col_name) { return col_name == part.first; });
			if (lookup != names.end()) {
				auto idx = NumericCast<idx_t>(lookup - names.begin());
				if (bind_data.filename_idx == idx) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
					                ERR_MSG("Option filename adds column \"", options.filename_column,
					                        "\", but a hive partition column with this name also exists. Try setting a "
					                        "different name: filename='<filename column name>'"));
				}
				// hive partitioning column also exists in file - override
				hive_partitioning_index = idx;
				return_types[idx] = options.GetHiveLogicalType(part.first);
			} else {
				// hive partitioning column does not exist in file - add a new column containing the key
				hive_partitioning_index = names.size();
				return_types.emplace_back(options.GetHiveLogicalType(part.first));
				names.emplace_back(part.first);
			}
			bind_data.hive_partitioning_indexes.emplace_back(part.first, hive_partitioning_index);
		}
	}
}

void MultiFileReader::GetVirtualColumns(ClientContext &context, MultiFileReaderBindData &bind_data,
                                        virtual_column_map_t &result) {
	if (!bind_data.filename_idx.IsValid() || bind_data.filename_idx == COLUMN_IDENTIFIER_FILENAME) {
		bind_data.filename_idx = COLUMN_IDENTIFIER_FILENAME;
		result.insert(std::make_pair(COLUMN_IDENTIFIER_FILENAME, TableColumn("filename", LogicalType::VARCHAR)));
	}
	result.insert(std::make_pair(COLUMN_IDENTIFIER_FILE_INDEX, TableColumn("file_index", LogicalType::UBIGINT)));
	result.insert(std::make_pair(COLUMN_IDENTIFIER_EMPTY, TableColumn("", LogicalType::BOOLEAN)));
}

void MultiFileReader::AddFileRowNumberColumn(virtual_column_map_t &result) {
	result.emplace(COLUMN_IDENTIFIER_FILE_ROW_NUMBER, TableColumn("file_row_number", LogicalType::BIGINT));
}

virtual_column_map_t MultiFileReader::FileRowNumberColumns(ClientContext &, optional_ptr<FunctionData>) {
	virtual_column_map_t result;
	AddFileRowNumberColumn(result);
	return result;
}

// Resolves `column_id` to a Value from info known without opening the file: filename, file_index,
// or hive partitioning columns. `hive_partitions` is a caller-owned lazy cache.
static bool TryResolvePreOpenConstant(column_t column_id, const OpenFileInfo &file, idx_t file_list_idx,
                                      const MultiFileReaderBindData &reader_bind, const MultiFileOptions &file_options,
                                      ClientContext &context, absl::btree_map<std::string, std::string> &hive_partitions,
                                      bool &hive_partitions_parsed, Value &out_constant) {
	if ((reader_bind.filename_idx.IsValid() && column_id == reader_bind.filename_idx.GetIndex()) ||
	    column_id == MultiFileReader::COLUMN_IDENTIFIER_FILENAME) {
		out_constant = Value(file.path);
		return true;
	}
	if (column_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX) {
		out_constant = Value::UBIGINT(file.file_index.IsValid() ? file.file_index.GetIndex() : file_list_idx);
		return true;
	}
	auto &hive = reader_bind.hive_partitioning_indexes;
	auto hp = absl::c_find_if(hive, [column_id](const HivePartitioningIndex &e) { return e.index == column_id; });
	if (hp == hive.end()) {
		return false;
	}
	if (!hive_partitions_parsed) {
		hive_partitions = HivePartitioning::Parse(file.path);
		hive_partitions_parsed = true;
	}
	auto entry = hive_partitions.find(hp->value);
	if (entry == hive_partitions.end()) {
		return false;
	}
	out_constant = file_options.GetHivePartitionValue(entry->second, hp->value, context);
	return true;
}

void MultiFileReader::FinalizeBind(MultiFileReaderData &reader_data, const MultiFileOptions &file_options,
                                   const MultiFileReaderBindData &options,
                                   const std::vector<MultiFileColumnDefinition> &global_columns,
                                   const std::vector<ColumnIndex> &global_column_ids, ClientContext &context,
                                   optional_ptr<MultiFileReaderGlobalState> global_state) {
	// create a map of name -> column index
	auto &local_columns = reader_data.reader->GetColumns();
	auto &file = reader_data.reader->file;
	case_insensitive_map_t<idx_t> name_map;
	// a column a file lacks is read as NULL when the schema is a union of the files - a schema given up front instead
	// says what such a column is read as, which the column mapper takes care of
	const bool missing_columns_are_null = file_options.SchemaIsUnion() && file_options.schema.empty();
	if (missing_columns_are_null) {
		for (idx_t col_idx = 0; col_idx < local_columns.size(); col_idx++) {
			auto &column = local_columns[col_idx];
			name_map[column.name.GetIdentifierName()] = col_idx;
		}
	}
	absl::btree_map<std::string, std::string> hive_partitions;
	bool hive_partitions_parsed = false;
	Value pre_open_constant;
	for (idx_t i = 0; i < global_column_ids.size(); i++) {
		auto global_idx = MultiFileGlobalIndex(i);
		auto &col_id = global_column_ids[i];
		auto column_id = col_id.GetPrimaryIndex();
		if (TryResolvePreOpenConstant(column_id, file, reader_data.reader->file_list_idx.GetIndex(), options,
		                              file_options, context, hive_partitions, hive_partitions_parsed,
		                              pre_open_constant)) {
			reader_data.constant_map.Add(global_idx, pre_open_constant);
			continue;
		}
		if (IsVirtualColumn(column_id)) {
			continue;
		}
		if (missing_columns_are_null) {
			auto &column = global_columns[column_id];
			auto &name = column.name;
			auto &type = column.type;

			auto entry = name_map.find(name.GetIdentifierName());
			bool not_present_in_file = entry == name_map.end();
			if (not_present_in_file) {
				// we need to project a column with name \"global_name\" - but it does not exist in the current file
				// push a NULL value of the specified type
				auto &constant_type = col_id.HasType() ? col_id.GetScanType() : type;
				reader_data.constant_map.Add(global_idx, Value(constant_type));
				continue;
			}
		}
	}
}

std::unique_ptr<MultiFileReaderGlobalState>
MultiFileReader::InitializeGlobalState(ClientContext &context, const MultiFileOptions &file_options,
                                       const MultiFileReaderBindData &bind_data, const MultiFileList &file_list,
                                       const std::vector<MultiFileColumnDefinition> &global_columns,
                                       const std::vector<ColumnIndex> &global_column_ids) {
	// By default, the multifilereader does not require any global state
	return nullptr;
}

ReaderInitializeType
MultiFileReader::CreateMapping(ClientContext &context, MultiFileReaderData &reader_data,
                               const std::vector<MultiFileColumnDefinition> &global_columns,
                               const std::vector<ColumnIndex> &global_column_ids, optional_ptr<TableFilterSet> filters,
                               MultiFileList &multi_file_list, const MultiFileReaderBindData &bind_data,
                               const virtual_column_map_t &virtual_columns, MultiFileColumnMappingMode mapping_mode) {
	MultiFileColumnMapper column_mapper(context, *this, reader_data, global_columns, global_column_ids, filters,
	                                    multi_file_list, virtual_columns);
	return column_mapper.CreateMapping(mapping_mode);
}

ReaderInitializeType MultiFileReader::CreateMapping(
    ClientContext &context, MultiFileReaderData &reader_data, const std::vector<MultiFileColumnDefinition> &global_columns,
    const std::vector<ColumnIndex> &global_column_ids, optional_ptr<TableFilterSet> filters, MultiFileList &multi_file_list,
    const MultiFileReaderBindData &bind_data, const virtual_column_map_t &virtual_columns) {
	return CreateMapping(context, reader_data, global_columns, global_column_ids, filters, multi_file_list, bind_data,
	                     virtual_columns, bind_data.mapping);
}

static std::string GetExtendedMultiFileError(const MultiFileBindData &bind_data, const Expression &expr,
                                        BaseFileReader &reader, idx_t expr_idx, std::string &first_message) {
	if (expr.GetExpressionType() != ExpressionType::OPERATOR_CAST) {
		// not a cast
		return std::string();
	}
	auto &cast_expr = expr.Cast<BoundFunctionExpression>();
	if (BoundCastExpression::Child(cast_expr).GetExpressionType() != ExpressionType::BOUND_REF) {
		return std::string();
	}
	auto &ref = BoundCastExpression::Child(cast_expr).Cast<BoundReferenceExpression>();
	auto &source_type = ref.GetReturnType();
	auto &target_type = cast_expr.GetReturnType();
	auto &columns = reader.GetColumns();
	auto local_col_id = reader.column_indexes[ref.Index()].GetPrimaryIndex();
	auto &local_col = columns[local_col_id];

	auto reader_type = reader.GetReaderType();
	const auto column_name = SQLQuotedIdentifier::ToString(local_col.name);
	const auto source_name = source_type.ToString();
	const auto target_name = target_type.ToString();
	std::string extended_error;
	if (!bind_data.table_columns.empty()) {
		// COPY .. FROM
		const auto function_name = absl::StrCat("read_", absl::AsciiStrToLower(reader_type));
		std::string target_column;
		if (expr_idx < bind_data.table_columns.size()) {
			target_column = absl::StrCat("\"", bind_data.table_columns[expr_idx], "\" ");
		}
		extended_error = absl::StrCat(
		    "In file \"", reader.GetFileName(), "\" the column ", column_name, " has type ", source_name,
		    ", but we are trying to load it into column ", target_column, "with type ", target_name,
		    ".\nThis means the ", reader_type,
		    " schema does not match the schema of the table.\nPossible solutions:\n* Insert by name instead of by "
		    "position using \"INSERT INTO tbl BY NAME SELECT * FROM ",
		    function_name,
		    "(...)\"\n* Manually specify which columns to insert using \"INSERT INTO tbl SELECT ... FROM ",
		    function_name, "(...)\"");
	} else {
		// read_parquet() with multiple files
		extended_error = absl::StrCat(
		    "In file \"", reader.GetFileName(), "\" the column ", column_name, " has type ", source_name,
		    ", but we are trying to read it as type ", target_name, ".\nThis can happen when reading multiple ",
		    reader_type, " files. The schema information is taken from the first ", reader_type,
		    " file by default. Possible solutions:\n* Enable the union_by_name=True option to combine the schema of "
		    "all ",
		    reader_type, " files\n* Use a COPY statement to automatically derive types from an existing table.");
	}
	first_message =
	    absl::StrCat("failed to cast column ", column_name, " from type ", source_name, " to ", target_name);
	return extended_error;
}

void MultiFileReader::FinalizeChunk(ClientContext &context, const MultiFileBindData &bind_data, BaseFileReader &reader,
                                    const MultiFileReaderData &reader_data, DataChunk &input_chunk,
                                    DataChunk &output_chunk, ExpressionExecutor &executor,
                                    optional_ptr<MultiFileReaderGlobalState> global_state) {
	executor.SetChunk(input_chunk);
	for (idx_t i = 0; i < executor.expressions.size(); i++) {
		try {
			executor.ExecuteExpression(i, output_chunk.data[i]);
		} catch (std::exception &ex) {
			// error while converting - try to create a nice error message
			ErrorData error(ex);
			if (error.Code() == ERRCODE_INTERNAL_ERROR) {
				throw;
			}
			auto &original_error = error.RawMessage();
			std::string first_message;
			std::string extended_error =
			    GetExtendedMultiFileError(bind_data, *executor.expressions[i], reader, i, first_message);
			THROW_SQL_ERROR(ERR_CODE(error.Code()),
			                ERR_MSG("Error while reading file \"", reader.GetFileName(), "\": ", first_message,
			                        first_message.empty() ? "" : ": ", original_error,
			                        extended_error.empty() ? "" : "\n\n", extended_error));
		}
	}
}

void MultiFileReader::GetPartitionData(ClientContext &context, const MultiFileReaderBindData &bind_data,
                                       const MultiFileReaderData &reader_data,
                                       optional_ptr<MultiFileReaderGlobalState> global_state,
                                       const OperatorPartitionInfo &partition_info,
                                       OperatorPartitionData &partition_data) {
	for (idx_t col : partition_info.partition_columns) {
		bool found_constant = false;
		for (auto &constant : reader_data.constant_map) {
			if (constant.column_idx.GetIndex() == col) {
				found_constant = true;
				partition_data.partition_data.emplace_back(constant.value);
				break;
			}
		}
		if (!found_constant) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("MultiFileReader::GetPartitionData - did not find constant for the given partition"));
		}
	}
}

TablePartitionInfo MultiFileReader::GetPartitionInfo(ClientContext &context, const MultiFileReaderBindData &bind_data,
                                                     TableFunctionPartitionInput &input) {
	// check if all of the columns are in the hive partition set
	for (auto &partition_col : input.partition_ids) {
		// check if this column is in the hive partitioned set
		bool found = false;
		for (auto &partition : bind_data.hive_partitioning_indexes) {
			if (partition.index == partition_col) {
				found = true;
				break;
			}
		}
		if (!found) {
			// the column is not partitioned - hive partitioning alone can't guarantee the groups are partitioned
			return TablePartitionInfo::NOT_PARTITIONED;
		}
	}
	// if all columns are in the hive partitioning set, we know that each partition will only have a single value
	// i.e. if the hive partitioning is by (YEAR, MONTH), each partition will have a single unique (YEAR, MONTH)
	return TablePartitionInfo::SINGLE_VALUE_PARTITIONS;
}

TableFunctionSet MultiFileReader::CreateFunctionSet(TableFunction table_function) {
	TableFunctionSet function_set {table_function.name};
	function_set.AddFunction(table_function);
	D_ASSERT(table_function.GetSignature().GetPositionalParameterCount() > 0 &&
	         table_function.GetSignature().GetParameter(0).GetType() == LogicalType::VARCHAR);
	// the list variant takes ANY as its child type: a file is either a path (VARCHAR) or a STRUCT/VARIANT
	// holding the path together with the options to open the file with
	auto list_function = table_function;
	auto &list_parameter = list_function.GetSignature().GetParameter(0);
	list_parameter.SetType(LogicalType::LIST(LogicalType::ANY));
	if (list_parameter.GetName() == "path") {
		list_parameter.SetName("paths");
	}
	function_set.AddFunction(std::move(list_function));
	// a single file can also be passed as a VARIANT - without this overload it would implicitly cast to VARCHAR
	// and the stringified variant would be read as a path
	table_function.GetSignature().GetParameter(0).SetType(LogicalType::VARIANT());
	function_set.AddFunction(std::move(table_function));
	return function_set;
}

std::unique_ptr<Expression> MultiFileReader::GetConstantVirtualColumn(MultiFileReaderData &reader_data, idx_t column_id,
                                                                 const LogicalType &type) {
	if (column_id == COLUMN_IDENTIFIER_EMPTY || column_id == COLUMN_IDENTIFIER_FILENAME) {
		return std::make_unique<BoundConstantExpression>(Value(type));
	}
	return nullptr;
}

MultiFileReaderVirtualColumnBinding
MultiFileReader::GetVirtualColumnExpression(ClientContext &, MultiFileReaderData &,
                                            const std::vector<MultiFileColumnDefinition> &, idx_t column_id,
                                            const LogicalType &type, MultiFileLocalIndex local_idx) {
	return MultiFileReaderVirtualColumnBinding(std::make_unique<BoundReferenceExpression>(type, local_idx.GetIndex()),
	                                           {column_id});
}

MultiFileReaderBindData MultiFileReader::BindUnionReader(ClientContext &context, std::vector<LogicalType> &return_types,
                                                         std::vector<Identifier> &names, MultiFileList &files,
                                                         MultiFileBindData &result, BaseFileReaderOptions &options,
                                                         MultiFileOptions &file_options) {
	D_ASSERT(file_options.union_by_name);
	std::vector<Identifier> union_col_names;
	std::vector<LogicalType> union_col_types;

	// obtain the set of union column names + types by unifying the types of all of the files
	// note that this requires opening readers for each file and reading the metadata of each file
	// note also that it requires fully expanding the MultiFileList
	auto materialized_file_list = files.GetAllFiles();
	auto union_readers = UnionByName::UnionCols(context, materialized_file_list, union_col_types, union_col_names,
	                                            options, file_options, *this, *result.interface);

	std::move(union_readers.begin(), union_readers.end(), std::back_inserter(result.union_readers));
	// perform the binding on the obtained set of names + types
	MultiFileReaderBindData bind_data;
	BindOptions(file_options, files, union_col_types, union_col_names, bind_data);
	names = union_col_names;
	return_types = union_col_types;
	result.Initialize(context, *result.union_readers[0]);
	D_ASSERT(names.size() == return_types.size());
	return bind_data;
}

MultiFileReaderBindData MultiFileReader::BindReader(ClientContext &context, std::vector<LogicalType> &return_types,
                                                    std::vector<Identifier> &names, MultiFileList &files,
                                                    MultiFileBindData &result, BaseFileReaderOptions &options,
                                                    MultiFileOptions &file_options) {
	if (file_options.union_by_name) {
		return BindUnionReader(context, return_types, names, files, result, options, file_options);
	}
	if (file_options.maximum_sample_files > 1) {
		return BindSampledReader(context, return_types, names, files, result, options, file_options);
	}
	return BindFirstReader(context, return_types, names, files, result, options, file_options);
}

MultiFileReaderBindData MultiFileReader::BindFirstReader(ClientContext &context, std::vector<LogicalType> &return_types,
                                                         std::vector<Identifier> &names, MultiFileList &files,
                                                         MultiFileBindData &result, BaseFileReaderOptions &options,
                                                         MultiFileOptions &file_options) {
	auto reader = CreateReader(context, files.GetFirstFile(), options, file_options, *result.interface);
	auto &columns = reader->GetColumns();
	for (auto &column : columns) {
		return_types.emplace_back(column.type);
		names.emplace_back(column.name);
	}
	result.Initialize(std::move(reader));
	MultiFileReaderBindData bind_data;
	BindOptions(file_options, files, return_types, names, bind_data);
	return bind_data;
}

MultiFileReaderBindData MultiFileReader::BindSampledReader(ClientContext &context, std::vector<LogicalType> &return_types,
                                                           std::vector<Identifier> &names, MultiFileList &files,
                                                           MultiFileBindData &result, BaseFileReaderOptions &options,
                                                           MultiFileOptions &file_options) {
	// gather the files we want to sample - note that we deliberately do not expand the entire file list here
	std::vector<OpenFileInfo> sampled_files;
	MultiFileListScanData file_scan;
	files.InitializeScan(file_scan);
	OpenFileInfo file;
	bool sampled_all_files = true;
	while (files.Scan(file_scan, file)) {
		if (sampled_files.size() >= file_options.maximum_sample_files) {
			sampled_all_files = false;
			break;
		}
		sampled_files.push_back(std::move(file));
	}
	if (sampled_files.size() <= 1) {
		// only a single file - there is nothing to combine
		return BindFirstReader(context, return_types, names, files, result, options, file_options);
	}

	// open the sampled files and combine their schemas into one
	std::vector<Identifier> union_col_names;
	std::vector<LogicalType> union_col_types;
	auto sampled_readers = UnionByName::UnionCols(context, sampled_files, union_col_types, union_col_names, options,
	                                              file_options, *this, *result.interface);
	names = union_col_names;
	return_types = union_col_types;

	if (sampled_all_files) {
		// we have opened every file - keep the readers around so they do not need to be opened again
		std::move(sampled_readers.begin(), sampled_readers.end(), std::back_inserter(result.union_readers));
		result.Initialize(context, *result.union_readers[0]);
	} else {
		// we only sampled a subset - the readers cannot be re-used, keep only the reader of the first file
		result.Initialize(context, *sampled_readers[0]);
	}
	MultiFileReaderBindData bind_data;
	BindOptions(file_options, files, return_types, names, bind_data);
	return bind_data;
}

ReaderInitializeType MultiFileReader::InitializeReader(MultiFileReaderData &reader_data,
                                                       const MultiFileBindData &bind_data,
                                                       const std::vector<MultiFileColumnDefinition> &global_columns,
                                                       const std::vector<ColumnIndex> &global_column_ids,
                                                       optional_ptr<TableFilterSet> table_filters,
                                                       ClientContext &context, MultiFileGlobalState &gstate) {
	// the file_row_number column is not a column of the file - it is read from the row number virtual column
	auto column_ids = global_column_ids;
	auto &file_row_number_idx = bind_data.reader_bind.file_row_number_idx;
	if (file_row_number_idx.IsValid()) {
		for (auto &column_id : column_ids) {
			if (column_id.GetPrimaryIndex() == file_row_number_idx.GetIndex()) {
				column_id = ColumnIndex(COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
			}
		}
	}
	FinalizeBind(reader_data, bind_data.file_options, bind_data.reader_bind, global_columns, column_ids, context,
	             gstate.multi_file_reader_state.get());
	return CreateMapping(context, reader_data, global_columns, column_ids, table_filters, gstate.file_list,
	                     bind_data.reader_bind, bind_data.virtual_columns);
}

std::shared_ptr<BaseFileReader> MultiFileReader::CreateReader(ClientContext &context, GlobalTableFunctionState &gstate,
                                                         BaseUnionData &union_data,
                                                         const MultiFileBindData &bind_data) {
	return bind_data.interface->CreateReader(context, gstate, union_data, bind_data);
}

std::shared_ptr<BaseFileReader> MultiFileReader::CreateReader(ClientContext &context, GlobalTableFunctionState &gstate,
                                                         const OpenFileInfo &file, idx_t file_idx,
                                                         const MultiFileBindData &bind_data) {
	return bind_data.interface->CreateReader(context, gstate, file, file_idx, bind_data);
}

std::shared_ptr<BaseFileReader> MultiFileReader::CreateReader(ClientContext &context, const OpenFileInfo &file,
                                                         BaseFileReaderOptions &options,
                                                         const MultiFileOptions &file_options,
                                                         MultiFileReaderInterface &interface) {
	return interface.CreateReader(context, file, options, file_options);
}

bool MultiFileReader::CanSkipFileFromFilters(ClientContext &context, const OpenFileInfo &file, idx_t file_list_idx,
                                             const MultiFileOptions &file_options,
                                             const MultiFileReaderBindData &reader_bind,
                                             const std::vector<ColumnIndex> &global_column_ids,
                                             optional_ptr<TableFilterSet> filters) {
	if (!filters) {
		return false;
	}

	absl::btree_map<std::string, std::string> hive_partitions;
	bool hive_partitions_parsed = false;
	Value constant;

	for (auto &it : *filters) {
		auto projection_idx = it.GetIndex().GetIndex();
		D_ASSERT(projection_idx < global_column_ids.size());
		auto column_id = global_column_ids[projection_idx].GetPrimaryIndex();
		if (!TryResolvePreOpenConstant(column_id, file, file_list_idx, reader_bind, file_options, context,
		                               hive_partitions, hive_partitions_parsed, constant)) {
			continue;
		}
		if (!EvaluateTableFilterAgainstConstant(context, it.Filter(), constant)) {
			return true;
		}
	}
	return false;
}

void MultiFileReader::PruneReaders(MultiFileBindData &data, MultiFileList &file_list) {
	irs::containers::NodeHashSet<std::string> file_set;

	// Avoid materializing the file list if there's nothing to prune
	if (!data.initial_reader && data.union_readers.empty()) {
		return;
	}

	for (const auto &file : file_list.Files()) {
		file_set.insert(file.path);
	}

	if (data.initial_reader) {
		// check if the initial reader should still be read
		auto entry = file_set.find(data.initial_reader->GetFileName());
		if (entry == file_set.end()) {
			data.initial_reader.reset();
		}
	}
	for (idx_t r = 0; r < data.union_readers.size(); r++) {
		if (!data.union_readers[r]) {
			data.union_readers.erase(data.union_readers.begin() + r);
			r--;
			continue;
		}
		// check if the union reader should still be read or not
		auto entry = file_set.find(data.union_readers[r]->GetFileName());
		if (entry == file_set.end()) {
			data.union_readers.erase(data.union_readers.begin() + r);
			r--;
			continue;
		}
	}
}

FileGlobInput MultiFileReader::GetGlobInput(MultiFileReaderInterface &interface) {
	return interface.GetGlobInput();
}

HivePartitioningIndex::HivePartitioningIndex(std::string value_p, idx_t index) : value(std::move(value_p)), index(index) {
}

void MultiFileOptions::AddBatchInfo(BindInfo &bind_info) const {
	bind_info.InsertOption("filename", Value(filename_column));
	bind_info.InsertOption("hive_partitioning", Value::BOOLEAN(hive_partitioning));
	bind_info.InsertOption("auto_detect_hive_partitioning", Value::BOOLEAN(auto_detect_hive_partitioning));
	bind_info.InsertOption("union_by_name", Value::BOOLEAN(union_by_name));
	bind_info.InsertOption("hive_types_autocast", Value::BOOLEAN(hive_types_autocast));
	bind_info.InsertOption("allow_empty", Value::BOOLEAN(allow_empty));
	bind_info.InsertOption("file_row_number", Value::BOOLEAN(file_row_number));
}

void UnionByName::CombineUnionTypes(const std::vector<std::string> &col_names, const std::vector<LogicalType> &sql_types,
                                    std::vector<LogicalType> &union_col_types, std::vector<Identifier> &union_col_names,
                                    identifier_map_t<idx_t> &union_names_map) {
	D_ASSERT(col_names.size() == sql_types.size());

	for (idx_t col = 0; col < col_names.size(); ++col) {
		Identifier col_name(col_names[col]);
		auto union_find = union_names_map.find(col_name);

		if (union_find != union_names_map.end()) {
			// given same name , union_col's type must compatible with col's type
			auto &current_type = union_col_types[union_find->second];
			auto compatible_type = LogicalType::DefaultForceMaxLogicalType(current_type, sql_types[col]);
			union_col_types[union_find->second] = compatible_type;
		} else {
			union_names_map[col_name] = union_col_names.size();
			union_col_names.emplace_back(col_name);
			union_col_types.emplace_back(sql_types[col]);
		}
	}
}

bool MultiFileOptions::AutoDetectHivePartitioningInternal(MultiFileList &files, ClientContext &context) {
	auto first_file = files.GetFirstFile();
	auto partitions = HivePartitioning::Parse(first_file.path);
	if (partitions.empty()) {
		// no partitions found in first file
		return false;
	}

	for (const auto &file : files.Files()) {
		auto new_partitions = HivePartitioning::Parse(file.path);
		if (new_partitions.size() != partitions.size()) {
			// partition count mismatch
			return false;
		}
		for (auto &part : new_partitions) {
			auto entry = partitions.find(part.first);
			if (entry == partitions.end()) {
				// differing partitions between files
				return false;
			}
		}
	}
	return true;
}
void MultiFileOptions::AutoDetectHiveTypesInternal(MultiFileList &files, ClientContext &context) {
	const LogicalType candidates[] = {LogicalType::DATE, LogicalType::TIMESTAMP, LogicalType::BIGINT};

	irs::containers::NodeHashMap<std::string, LogicalType> detected_types;
	for (const auto &file : files.Files()) {
		auto partitions = HivePartitioning::Parse(file.path);
		if (partitions.empty()) {
			return;
		}

		for (auto &part : partitions) {
			const std::string &name = part.first;
			if (hive_types_schema.find(name) != hive_types_schema.end()) {
				// type was explicitly provided by the user
				continue;
			}
			if (HivePartitioning::IsNull(part.second)) {
				continue; // don't update detected_types for this partition/file
			}
			LogicalType detected_type = LogicalType::VARCHAR;
			Value value(part.second);
			for (auto &candidate : candidates) {
				const bool success = value.TryCastAs(context, candidate, nullptr, true).has_value();
				if (success) {
					detected_type = candidate;
					break;
				}
			}
			auto entry = detected_types.find(name);
			if (entry == detected_types.end()) {
				// type was not yet detected - insert it
				detected_types.insert(std::make_pair(name, std::move(detected_type)));
			} else {
				// type was already detected - check if the type matches
				// if not promote to VARCHAR
				if (entry->second != detected_type) {
					entry->second = LogicalType::VARCHAR;
				}
			}
		}
	}
	for (auto &entry : detected_types) {
		hive_types_schema.insert(std::make_pair(entry.first, std::move(entry.second)));
	}
}
void MultiFileOptions::AutoDetectHivePartitioning(MultiFileList &files, ClientContext &context) {
	if (files.GetExpandResult() == FileExpandResult::NO_FILES) {
		return;
	}
	const bool hp_explicitly_disabled = !auto_detect_hive_partitioning && !hive_partitioning;
	const bool ht_enabled = !hive_types_schema.empty();
	if (hp_explicitly_disabled && ht_enabled) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("cannot disable hive_partitioning when hive_types is enabled"));
	}
	if (ht_enabled && auto_detect_hive_partitioning && !hive_partitioning) {
		// hive_types flag implies hive_partitioning
		hive_partitioning = true;
		auto_detect_hive_partitioning = false;
	}
	if (auto_detect_hive_partitioning) {
		hive_partitioning = AutoDetectHivePartitioningInternal(files, context);
	}
	if (hive_partitioning && hive_types_autocast) {
		AutoDetectHiveTypesInternal(files, context);
	}
}
void MultiFileOptions::VerifyHiveTypesArePartitions(const absl::btree_map<std::string, std::string> &partitions) const {
	for (auto &hive_type : hive_types_schema) {
		if (partitions.find(hive_type.first) == partitions.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN), ERR_MSG("Unknown hive_type: \"", hive_type.first, "\" does not appear to be a partition"));
		}
	}
}
LogicalType MultiFileOptions::GetHiveLogicalType(std::string_view hive_partition_column) const {
	if (!hive_types_schema.empty()) {
		auto it = hive_types_schema.find(hive_partition_column);
		if (it != hive_types_schema.end()) {
			return it->second;
		}
	}
	return LogicalType::VARCHAR;
}

void MultiFileOptions::SetMaximumSampleFiles(const Identifier &key, const Value &val) {
	if (val.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG("Cannot use NULL as argument to key ", SQLQuotedIdentifier::ToString(key)));
	}
	if (!TrySetMaximumSampleFiles(val)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG(SQLQuotedIdentifier::ToString(key),
		                        " parameter must be positive, or -1 to remove the limit on the number of files used "
		                        "to determine the schema."));
	}
}

bool MultiFileOptions::TrySetMaximumSampleFiles(const Value &val) {
	if (val.IsNull()) {
		return false;
	}
	auto sample_files = val.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
	if (sample_files == -1) {
		maximum_sample_files = NumericLimits<idx_t>::Maximum();
		return true;
	}
	if (sample_files <= 0) {
		return false;
	}
	maximum_sample_files = NumericCast<idx_t>(sample_files);
	return true;
}

bool MultiFileOptions::AnySet() const {
	return filename || hive_partitioning || union_by_name || !schema.empty();
}

Value MultiFileOptions::GetHivePartitionValue(std::string_view value, std::string_view key,
                                              ClientContext &context) const {
	auto it = hive_types_schema.find(key);
	if (it == hive_types_schema.end()) {
		return HivePartitioning::GetValue(context, key, value, LogicalType::VARCHAR);
	}
	return HivePartitioning::GetValue(context, key, value, it->second);
}

} // namespace duckdb
