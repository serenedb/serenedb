#include "iresearch/common/multi_file/multi_file_function.hpp"
#include "iresearch/common/multi_file/union_by_name.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"

namespace duckdb {

MultiFileGlobalState::MultiFileGlobalState(MultiFileList &file_list_p) : file_list(file_list_p) {
}

MultiFileGlobalState::MultiFileGlobalState(std::unique_ptr<MultiFileList> owned_file_list_p)
    : file_list(*owned_file_list_p), owned_file_list(std::move(owned_file_list_p)) {
}

MultiFileGlobalState::~MultiFileGlobalState() {
	if (read_ahead) {
		// the file opens scheduled on the async pool reference this state - wait for them before it goes away
		read_ahead->CancelAndDrain();
	}
}

bool MultiFileGlobalState::ClaimsInOrder(ClientContext &context) {
	return Settings::Get<PreserveInsertionOrderSetting>(context);
}

MultiFileReaderInterface::~MultiFileReaderInterface() {
}

void MultiFileReaderInterface::InitializeInterface(ClientContext &context, MultiFileReader &reader,
                                                   MultiFileList &file_list) {
}

void MultiFileReaderInterface::InitializeFileOptions(MultiFileOptions &file_options) {
}

void MultiFileReaderInterface::FinalizeCopyBind(ClientContext &context, BaseFileReaderOptions &options,
                                                const std::vector<Identifier> &expected_names,
                                                const std::vector<LogicalType> &expected_types) {
}

optional_idx MultiFileReaderInterface::MaxThreads(const MultiFileBindData &bind_data_p,
                                                  const MultiFileGlobalState &global_state,
                                                  FileExpandResult expand_result) {
	return optional_idx();
}

optional_idx MultiFileReaderInterface::MaxThreads(ClientContext &context, const MultiFileBindData &bind_data_p,
                                                  const MultiFileGlobalState &global_state,
                                                  FileExpandResult expand_result) {
	return MaxThreads(bind_data_p, global_state, expand_result);
}

void MultiFileReaderInterface::CombineSchemas(ClientContext &context,
                                              const std::vector<std::shared_ptr<BaseUnionData>> &union_data, bool union_by_name,
                                              std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	identifier_map_t<idx_t> union_names_map;
	for (auto &data : union_data) {
		UnionByName::CombineUnionTypes(data->names, data->types, return_types, names, union_names_map);
	}
}

void MultiFileReaderInterface::FinalizeBindData(MultiFileBindData &multi_file_data) {
}

std::shared_ptr<BaseFileReader> MultiFileReaderInterface::CreateReader(ClientContext &context, const OpenFileInfo &file,
                                                                  BaseFileReaderOptions &options,
                                                                  const MultiFileOptions &file_options) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("MultiFileReaderInterface::CreateReader is not implemented for this file interface"));
}

void MultiFileReaderInterface::GetBindInfo(const TableFunctionData &bind_data, BindInfo &info) {
}

void MultiFileReaderInterface::GetVirtualColumns(ClientContext &context, MultiFileBindData &bind_data,
                                                 virtual_column_map_t &result) {
}

void MultiFileReaderInterface::FinishReading(ClientContext &context, GlobalTableFunctionState &global_state,
                                             LocalTableFunctionState &local_state) {
}

std::unique_ptr<MultiFileReaderInterface> MultiFileReaderInterface::Copy() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("MultiFileReaderInterface::Copy is not implemented for this file interface"));
}

FileGlobInput MultiFileReaderInterface::GetGlobInput() {
	return FileGlobOptions::DISALLOW_EMPTY;
}

} // namespace duckdb
