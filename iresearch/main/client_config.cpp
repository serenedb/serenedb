#include "iresearch/main/client_config.hpp"

#include "iresearch/common/file_system.hpp"

namespace duckdb {

void ClientConfig::SetDefaultStreamingBufferSize() {
	auto memory = FileSystem::GetAvailableMemory();
	auto default_size = ClientConfig().max_streaming_buffer_size;
	if (!memory.IsValid()) {
		max_streaming_buffer_size = default_size;
		return;
	}
	max_streaming_buffer_size = std::min(memory.GetIndex(), default_size);
}

} // namespace duckdb
