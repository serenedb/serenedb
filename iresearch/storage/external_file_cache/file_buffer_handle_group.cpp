#include "iresearch/storage/external_file_cache/file_buffer_handle_group.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/helper.hpp"

namespace duckdb {

FileBufferHandleGroup::FileBufferHandleGroup(std::vector<FilePin> handles_p) : handles(std::move(handles_p)) {
}

const std::vector<FilePin> &FileBufferHandleGroup::GetHandles() const {
	return handles;
}

FilePin FileBufferHandleGroup::Share(idx_t index, idx_t offset, idx_t size) {
	D_ASSERT(index < handles.size());
	return handles[index].Share(offset, size);
}

void FileBufferHandleGroup::CopyTo(data_ptr_t dest, idx_t nr_bytes) const {
	idx_t copied = 0;
	for (auto &pin : handles) {
		if (copied >= nr_bytes) {
			break;
		}
		const idx_t to_copy = MinValue(pin.Size(), nr_bytes - copied);
		if (to_copy == 0) {
			continue;
		}
		memcpy(dest + copied, pin.Ptr(), to_copy);
		copied += to_copy;
	}
	if (copied != nr_bytes) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("FileBufferHandleGroup::CopyTo: handles contain ", copied, " bytes but ", nr_bytes,
		                        " were requested"));
	}
}

} // namespace duckdb
