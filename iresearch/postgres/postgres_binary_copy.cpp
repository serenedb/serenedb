#include "iresearch/postgres/postgres_binary_copy.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/postgres/postgres_binary_writer.hpp"
#include "iresearch/postgres/postgres_binary_file_reader.hpp"
#include "iresearch/common/serializer/buffered_file_writer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/formats/copy_options.hpp"

namespace duckdb {

struct PostgresBinaryCopyGlobalState : public GlobalFunctionData {
	explicit PostgresBinaryCopyGlobalState(ClientContext &context) {
		copy_state.Initialize(context);
	}

	void Flush(PostgresBinaryWriter &writer) {
		file_writer->WriteData(writer.stream.GetData(), writer.stream.GetPosition());
	}

	void WriteHeader() {
		PostgresBinaryWriter writer(copy_state);
		writer.WriteHeader();
		Flush(writer);
	}

	void WriteChunk(DataChunk &chunk) {
		chunk.Flatten();
		PostgresBinaryWriter writer(copy_state);
		for (idx_t r = 0; r < chunk.size(); r++) {
			writer.BeginRow(chunk.ColumnCount());
			for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
				auto &col = chunk.data[c];
				writer.WriteValue(col, r);
			}
			writer.FinishRow();
		}
		Flush(writer);
	}

	void Flush() {
		// write the footer
		PostgresBinaryWriter writer(copy_state);
		writer.WriteFooter();
		Flush(writer);
		// flush and close the file
		file_writer->Flush();
		file_writer.reset();
	}

public:
	std::unique_ptr<BufferedFileWriter> file_writer;
	PostgresCopyState copy_state;
};

struct PostgresBinaryWriteBindData : public TableFunctionData {};

std::unique_ptr<FunctionData> PostgresBinaryCopyFunction::PostgresBinaryWriteBind(ClientContext &context,
                                                                             CopyFunctionBindInput &input,
                                                                             const std::vector<Identifier> &names,
                                                                             const std::vector<LogicalType> &sql_types) {
	return std::make_unique<PostgresBinaryWriteBindData>();
}

std::unique_ptr<GlobalFunctionData>
PostgresBinaryCopyFunction::PostgresBinaryWriteInitializeGlobal(ClientContext &context, FunctionData &bind_data,
                                                                const std::string &file_path) {
	auto result = std::make_unique<PostgresBinaryCopyGlobalState>(context);
	auto &fs = FileSystem::GetFileSystem(context);
	result->file_writer = std::make_unique<BufferedFileWriter>(fs, file_path);
	// write the header
	result->WriteHeader();
	return std::move(result);
}

std::unique_ptr<LocalFunctionData>
PostgresBinaryCopyFunction::PostgresBinaryWriteInitializeLocal(ExecutionContext &context, FunctionData &bind_data_p) {
	return std::make_unique<LocalFunctionData>();
}

void PostgresBinaryCopyFunction::PostgresBinaryWriteSink(ExecutionContext &context, FunctionData &bind_data_p,
                                                         GlobalFunctionData &gstate_p, LocalFunctionData &lstate,
                                                         DataChunk &input) {
	auto &gstate = gstate_p.Cast<PostgresBinaryCopyGlobalState>();
	gstate.WriteChunk(input);
}

void PostgresBinaryCopyFunction::PostgresBinaryWriteCombine(ExecutionContext &context, FunctionData &bind_data,
                                                            GlobalFunctionData &gstate, LocalFunctionData &lstate) {
}

void PostgresBinaryCopyFunction::PostgresBinaryWriteFinalize(ClientContext &context, FunctionData &bind_data,
                                                             GlobalFunctionData &gstate_p) {
	auto &gstate = gstate_p.Cast<PostgresBinaryCopyGlobalState>();
	// write the footer and close the file
	gstate.Flush();
}

struct PostgresBinaryReadBindData : public TableFunctionData {
	std::string file_path;
	std::vector<Identifier> names;
	std::vector<LogicalType> types;
	std::vector<PostgresType> postgres_types;
	idx_t buffer_size = PostgresBinaryFileReader::DEFAULT_BUFFER_SIZE;
	FileCompressionType compression = FileCompressionType::AUTO_DETECT;

	std::unique_ptr<FunctionData> Copy() const override {
		auto copy = std::make_unique<PostgresBinaryReadBindData>();
		copy->file_path = file_path;
		copy->names = names;
		copy->types = types;
		copy->postgres_types = postgres_types;
		copy->buffer_size = buffer_size;
		copy->compression = compression;
		return std::move(copy);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<PostgresBinaryReadBindData>();
		return file_path == other.file_path && names == other.names && types == other.types &&
		       buffer_size == other.buffer_size && compression == other.compression;
	}
};

struct PostgresBinaryReadGlobalState : public GlobalTableFunctionState {
	std::unique_ptr<PostgresBinaryFileReader> reader;
	bool finished = false;
};

std::unique_ptr<FunctionData> PostgresBinaryCopyFunction::PostgresBinaryReadBind(ClientContext &context,
                                                                            CopyFromFunctionBindInput &info,
                                                                            std::vector<Identifier> &expected_names,
                                                                            std::vector<LogicalType> &expected_types) {
	auto result = std::make_unique<PostgresBinaryReadBindData>();
	result->file_path = info.info.file_path;
	auto compression = info.info.options.find("file_compression");
	if (compression != info.info.options.end()) {
		auto dialect = CopyDialect::ForPostgres(CopyFormat::BINARY, true);
		result->compression = ParseCopyOption(dialect, compression->first, compression->second).compression;
	}
	result->names = expected_names;
	result->types = expected_types;
	for (auto &type : expected_types) {
		result->postgres_types.push_back(PostgresUtils::CreateEmptyPostgresType(type));
	}
	return std::move(result);
}

static std::unique_ptr<GlobalTableFunctionState> PostgresBinaryReadInitGlobal(ClientContext &context,
                                                                         TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<PostgresBinaryReadBindData>();
	auto result = std::make_unique<PostgresBinaryReadGlobalState>();
	PostgresTypeConfig type_config = PostgresTypeConfig::FromContext(context);
	result->reader = std::make_unique<PostgresBinaryFileReader>(context, bind_data.file_path, bind_data.types,
	                                                     bind_data.postgres_types, type_config, bind_data.compression,
	                                                     bind_data.buffer_size);
	return std::move(result);
}

static void PostgresBinaryReadScan(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<PostgresBinaryReadGlobalState>();
	if (gstate.finished) {
		return;
	}
	if (!gstate.reader->ReadChunk(output)) {
		gstate.finished = true;
	}
}

static std::unique_ptr<FunctionData> ReadPostgresBinaryBind(ClientContext &context, TableFunctionBindInput &input,
                                                       std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto result = std::make_unique<PostgresBinaryReadBindData>();
	result->file_path = input.inputs[0].GetValue<std::string>();
	context.CheckFileAccess(result->file_path, RoleCapability::ReadServerFiles);

	if (!input.named_parameters.contains("columns")) {
		throw BinderException("read_postgres_binary requires a 'columns' parameter, "
		                      "e.g. columns={col1: 'INTEGER', col2: 'VARCHAR'}");
	}
	auto &columns = input.named_parameters.at("columns");
	auto &column_map = StructValue::GetChildren(columns);
	auto &struct_type = columns.type();
	for (idx_t i = 0; i < column_map.size(); i++) {
		auto &col_name = StructType::GetChildName(struct_type, i);
		auto col_type_str = column_map[i].GetValue<std::string>();
		auto col_type = TransformStringToLogicalType(col_type_str, context);

		names.push_back(col_name);
		return_types.push_back(col_type);
		result->postgres_types.push_back(PostgresUtils::CreateEmptyPostgresType(col_type));
	}

	result->names = names;
	result->types = return_types;

	if (input.named_parameters.contains("buffer_size")) {
		result->buffer_size = input.named_parameters.at("buffer_size").GetValue<uint64_t>();
		if (result->buffer_size < PostgresBinaryFileReader::COPY_FILE_HEADER_SIZE) {
			throw BinderException("buffer_size must be at least %llu bytes to hold the Postgres binary COPY header",
			                      PostgresBinaryFileReader::COPY_FILE_HEADER_SIZE);
		}
	}
	auto compression = input.named_parameters.find("file_compression");
	if (compression != input.named_parameters.end()) {
		result->compression = ParseFileCompressionOption(compression->second);
	}

	return std::move(result);
}

static void PostgresBinaryReadSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data_p,
                                        const BoundTableFunction &function) {
	auto &bind_data = bind_data_p->Cast<PostgresBinaryReadBindData>();
	serializer.WriteProperty(100, "file_path", bind_data.file_path);
	serializer.WriteProperty(101, "names", bind_data.names);
	serializer.WriteProperty(102, "types", bind_data.types);
	serializer.WriteProperty(103, "buffer_size", bind_data.buffer_size);
	serializer.WritePropertyWithDefault(104, "file_compression", bind_data.compression.ToString(),
	                                    FileCompressionType::AUTO_DETECT.ToString());
}

static std::unique_ptr<FunctionData> PostgresBinaryReadDeserialize(Deserializer &deserializer,
                                                              BoundTableFunction &function) {
	auto result = std::make_unique<PostgresBinaryReadBindData>();
	deserializer.ReadProperty(100, "file_path", result->file_path);
	deserializer.ReadProperty(101, "names", result->names);
	deserializer.ReadProperty(102, "types", result->types);
	deserializer.ReadProperty(103, "buffer_size", result->buffer_size);
	result->compression = deserializer.ReadPropertyWithExplicitDefault<std::string>(
	    104, "file_compression", FileCompressionType::AUTO_DETECT.ToString());
	for (auto &type : result->types) {
		result->postgres_types.push_back(PostgresUtils::CreateEmptyPostgresType(type));
	}
	return std::move(result);
}

PostgresBinaryCopyFunction::PostgresBinaryCopyFunction() : CopyFunction("postgres_binary") {
	copy_to_bind = PostgresBinaryWriteBind;
	copy_to_initialize_global = PostgresBinaryWriteInitializeGlobal;
	copy_to_initialize_local = PostgresBinaryWriteInitializeLocal;
	copy_to_sink = PostgresBinaryWriteSink;
	copy_to_combine = PostgresBinaryWriteCombine;
	copy_to_finalize = PostgresBinaryWriteFinalize;

	copy_from_bind = PostgresBinaryReadBind;
	copy_from_function = PostgresReadBinaryFunction();
}

static FunctionSignature ReadPostgresBinarySignature() {
	FunctionSignature signature;
	signature.AddParameter("file_path", LogicalType::VARCHAR).WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("columns", LogicalType::ANY)
		    .Add("buffer_size", LogicalType::UBIGINT)
		    .Add("file_compression", LogicalType::VARCHAR);
	});
	return signature;
}

PostgresReadBinaryFunction::PostgresReadBinaryFunction()
    : TableFunction("read_postgres_binary", ReadPostgresBinarySignature(), PostgresBinaryReadScan,
                    ReadPostgresBinaryBind, PostgresBinaryReadInitGlobal) {
	serialize = PostgresBinaryReadSerialize;
	deserialize = PostgresBinaryReadDeserialize;
}

} // namespace duckdb
