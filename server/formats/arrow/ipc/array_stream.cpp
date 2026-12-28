////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/arrow/ipc/array_stream.hpp"

#include "server/formats/arrow/schema_util.hpp"

namespace duckdb {
namespace ext_arrow {

IpcArrayStream::IpcArrayStream(std::unique_ptr<IPCStreamReader> reader)
  : owned_reader(std::move(reader)), reader(owned_reader.get()) {}

IpcArrayStream::IpcArrayStream(IPCStreamReader& borrowed_reader,
                               std::function<void(ArrowArray*)> next)
  : reader(&borrowed_reader), next(std::move(next)) {}

void IpcArrayStream::ToArrayStream(ArrowArrayStream* stream) {
  auto private_data = owned_reader
                        ? new IpcArrayStream(std::move(owned_reader))
                        : new IpcArrayStream(*reader, std::move(next));
  stream->private_data = private_data;
  stream->get_schema = [](ArrowArrayStream* stream, ArrowSchema* out) {
    auto& self = *static_cast<IpcArrayStream*>(stream->private_data);
    return self.Wrap(
      [&] { ArrowSchemaCopy(*self.reader->GetOutputSchema(), *out); });
  };
  stream->get_next = [](ArrowArrayStream* stream, ArrowArray* out) {
    auto& self = *static_cast<IpcArrayStream*>(stream->private_data);
    return self.Wrap([&] {
      if (self.next) {
        self.next(out);
      } else {
        self.reader->GetNextBatch(out);
      }
    });
  };
  stream->get_last_error = [](ArrowArrayStream* stream) {
    return static_cast<IpcArrayStream*>(stream->private_data)->last_msg.c_str();
  };
  stream->release = [](ArrowArrayStream* stream) {
    delete static_cast<IpcArrayStream*>(stream->private_data);
    stream->release = nullptr;
  };
}

}  // namespace ext_arrow
}  // namespace duckdb
