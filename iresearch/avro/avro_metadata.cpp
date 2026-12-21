#include "iresearch/avro/avro_metadata.hpp"

#include "iresearch/avro/avro_reader.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/main/client_context.hpp"
#include "utf8proc_wrapper.hpp"

namespace duckdb {

namespace {

struct AvroMetadataBindData : public TableFunctionData {
	std::string file_path;
};

struct AvroMetadataGlobalState : public GlobalTableFunctionState {
	std::vector<AvroMetadataEntry> metadata;
	idx_t offset = 0;
};

std::unique_ptr<FunctionData> AvroMetadataBind(ClientContext &context, TableFunctionBindInput &input,
                                          std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto result = std::make_unique<AvroMetadataBindData>();
	result->file_path = input.inputs[0].ToString();
	context.CheckFileAccess(result->file_path, RoleCapability::ReadServerFiles);
	names.emplace_back("key");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("value");
	return_types.emplace_back(LogicalType::BLOB);
	return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> AvroMetadataInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<AvroMetadataBindData>();
	auto result = std::make_unique<AvroMetadataGlobalState>();
	AvroSource source(context, OpenFileInfo(bind_data.file_path));
	result->metadata = std::move(source.header.metadata);
	for (auto &entry : result->metadata) {
		if (!Utf8Proc::IsValid(entry.key.data(), entry.key.size())) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
			                ERR_MSG("Avro file \"", bind_data.file_path, "\" has a metadata key that is not valid UTF-8"));
		}
	}
	return std::move(result);
}

void AvroMetadataFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &gstate = data_p.global_state->Cast<AvroMetadataGlobalState>();
	const idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, gstate.metadata.size() - gstate.offset);
	auto keys = FlatVector::Writer<string_t>(output.data[0], count);
	auto values = FlatVector::Writer<string_t>(output.data[1], count);
	for (idx_t i = 0; i < count; i++) {
		auto &entry = gstate.metadata[gstate.offset + i];
		keys.WriteValue(string_t(entry.key));
		values.WriteValue(string_t(entry.value));
	}
	gstate.offset += count;
	output.SetChildCardinality(count);
}

} // namespace

TableFunction AvroMetadata::GetFunction() {
	return TableFunction("avro_metadata", FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
	                     AvroMetadataFunction, AvroMetadataBind, AvroMetadataInit);
}

} // namespace duckdb
