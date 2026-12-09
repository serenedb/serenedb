//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// ipc/array_stream.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/error_data.hpp"

#include <functional>
#include "iresearch/arrow/ipc/stream_reader/base_stream_reader.hpp"

namespace duckdb {
namespace ext_arrow {

//! Exposes an IPC reader as an Arrow C stream
class IpcArrayStream {
public:
	explicit IpcArrayStream(unique_ptr<IPCStreamReader> reader);
	//! Streams from a reader that the caller keeps alive for longer than the stream; next, if given, makes the
	//! batches instead of the reader
	explicit IpcArrayStream(IPCStreamReader &borrowed_reader, std::function<void(ArrowArray *)> next = nullptr);

	IPCStreamReader &Reader() const;

	void ToArrayStream(ArrowArrayStream *stream);

private:
	template <typename Func>
	int Wrap(Func &&func) {
		try {
			func();
			return 0;
		} catch (std::exception &e) {
			last_msg = ErrorData(e).RawMessage();
			return EIO;
		}
	}

	unique_ptr<IPCStreamReader> owned_reader;
	IPCStreamReader *reader;
	std::function<void(ArrowArray *)> next;
	string last_msg;
};

} // namespace ext_arrow
} // namespace duckdb
