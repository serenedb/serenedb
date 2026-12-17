#include "iresearch/common/file_opener.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system_wrapper.hpp"
#include "iresearch/planner/binder.hpp"

#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/core/metadata/snapshot/iceberg_snapshot.hpp"

#include <absl/strings/ascii.h>
#include <string>

namespace duckdb {

static std::string SnapshotOperationToString(IcebergSnapshotOperationType type) {
	switch (type) {
	case IcebergSnapshotOperationType::APPEND:
		return "append";
	case IcebergSnapshotOperationType::REPLACE:
		return "replace";
	case IcebergSnapshotOperationType::OVERWRITE:
		return "overwrite";
	case IcebergSnapshotOperationType::DELETE:
		return "delete";
	default:
		return "unknown";
	}
}

struct IcebergSnaphotsBindData : public TableFunctionData {
	IcebergSnaphotsBindData() {};
	IcebergTableMetadata metadata {IcebergTableMetadataSchemas {}};
};

struct IcebergSnapshotGlobalTableFunctionState : public GlobalTableFunctionState {
public:
	static std::unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		auto &bind_data = input.bind_data->Cast<IcebergSnaphotsBindData>();
		auto global_state = std::make_unique<IcebergSnapshotGlobalTableFunctionState>();

		global_state->metadata = bind_data.metadata.Copy();

		auto &info = global_state->metadata;
		global_state->snapshot_it = info.snapshots.begin();
		return std::move(global_state);
	}

	IcebergTableMetadata metadata {IcebergTableMetadataSchemas {}};
	irs::containers::NodeHashMap<int64_t, IcebergSnapshot>::iterator snapshot_it;
};

static std::unique_ptr<FunctionData> IcebergSnapshotsBind(ClientContext &context, TableFunctionBindInput &input,
                                                     std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto bind_data = std::make_unique<IcebergSnaphotsBindData>();
	IcebergOptions options;
	for (auto &kv : input.named_parameters) {
		auto loption = absl::AsciiStrToLower(kv.first.GetIdentifierName());
		if (loption == "metadata_compression_codec") {
			options.metadata_compression_codec = StringValue::Get(kv.second);
		} else if (loption == "version") {
			options.table_version = StringValue::Get(kv.second.DefaultCastAs(LogicalType::VARCHAR));
			options.version_explicitly_set = true;
		} else if (loption == "version_name_format") {
			auto value = StringValue::Get(kv.second);
			auto string_substitutions = IcebergUtils::CountOccurrences(value, "%s");
			if (string_substitutions != 2) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("'version_name_format' has to contain two occurrences of '%s' in it, found ",
				                        string_substitutions));
			}
			options.version_name_format = value;
		}
	}
	auto input_string = input.inputs[0].ToString();
	CatalogEntryRetriever own_retriever(context);
	auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
	bind_data->metadata = std::move(IcebergUtils::ResolveTableMetadata(retriever, input_string, options).metadata);

	names.emplace_back("sequence_number");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("snapshot_id");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("timestamp_ms");
	return_types.emplace_back(LogicalType::TIMESTAMP_MS);

	names.emplace_back("manifest_list");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("operation");
	return_types.emplace_back(LogicalType::VARCHAR);

	return std::move(bind_data);
}

// Snapshots function
static void IcebergSnapshotsFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &global_state = data.global_state->Cast<IcebergSnapshotGlobalTableFunctionState>();
	idx_t i = 0;
	auto &it = global_state.snapshot_it;
	auto end = global_state.metadata.snapshots.end();
	for (; it != end; it++) {
		if (i >= STANDARD_VECTOR_SIZE) {
			break;
		}

		auto &snapshot = it->second;

		if (!snapshot.sequence_number) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED), ERR_MSG("snapshot.sequence_number is not set"));
		}
		if (!snapshot.snapshot_id) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED), ERR_MSG("snapshot.snapshot_id is not set"));
		}
		FlatVector::GetDataMutable<uint64_t>(output.data[0])[i] = *snapshot.sequence_number;
		FlatVector::GetDataMutable<uint64_t>(output.data[1])[i] = *snapshot.snapshot_id;
		FlatVector::GetDataMutable<timestamp_ms_t>(output.data[2])[i] = snapshot.timestamp_ms;
		if (snapshot.manifest_list.empty()) {
			FlatVector::SetNull(output.data[3], i, true);
		} else {
			string_t manifest_string_t = StringVector::AddString(output.data[3], string_t(snapshot.manifest_list));
			FlatVector::GetDataMutable<string_t>(output.data[3])[i] = manifest_string_t;
		}
		auto operation_str = SnapshotOperationToString(snapshot.operation);
		FlatVector::GetDataMutable<string_t>(output.data[4])[i] =
		    StringVector::AddString(output.data[4], operation_str);
		i++;
	}
	output.SetChildCardinality(i);
}

TableFunctionSet IcebergFunctions::GetIcebergSnapshotsFunction() {
	TableFunctionSet function_set("iceberg_snapshots");
	TableFunction table_function(FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
	                             IcebergSnapshotsFunction, IcebergSnapshotsBind,
	                             IcebergSnapshotGlobalTableFunctionState::Init);
	table_function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("metadata_compression_codec", LogicalType::VARCHAR)
		    .Add("version", LogicalType::ANY)
		    .Add("version_name_format", LogicalType::VARCHAR);
	});
	function_set.AddFunction(table_function);
	return function_set;
}

} // namespace duckdb
