////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/functional/function_ref.h>

#include <duckdb/common/constants.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/serializer/buffered_file_writer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/common/serializer/serialization_traits.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/formats/flush_state.hpp"

namespace irs::format_utils {

inline constexpr duckdb::field_id_t kMetaFieldPacked =
  duckdb::MESSAGE_TERMINATOR_FIELD_ID - 1;

using MetaWriter = absl::FunctionRef<void(duckdb::BinarySerializer&)>;
using MetaReader = absl::FunctionRef<void(duckdb::BinaryDeserializer&)>;
using MetaStreamReader = absl::FunctionRef<void(duckdb::BinaryDeserializer&,
                                                duckdb::InputFileReader&)>;
using MetaName = absl::FunctionRef<std::string()>;

void Serialize(duckdb::WriteStream& stream, MetaWriter write);

std::string Serialize(MetaWriter write);

void Deserialize(MetaName what, duckdb::InputFileReader& stream,
                 MetaReader read);

std::string PackMeta(MetaWriter write);

void UnpackMeta(MetaName what, std::string_view meta, MetaStreamReader read);

void UnpackMeta(MetaName what, std::string_view meta, MetaReader read);

void WriteBytes(duckdb::BinarySerializer& out, duckdb::field_id_t field,
                const char* tag, std::string_view bytes);

void WriteEncoded(duckdb::BinarySerializer& out, duckdb::field_id_t field,
                  const char* tag,
                  absl::FunctionRef<void(duckdb::WriteStream&)> encode);

std::string_view ReadBytes(duckdb::BinaryDeserializer& in,
                           duckdb::InputFileReader& stream,
                           duckdb::field_id_t field, const char* tag);

std::string_view ReadOptionalBytes(duckdb::BinaryDeserializer& in,
                                   duckdb::InputFileReader& stream,
                                   duckdb::field_id_t field, const char* tag);

void CheckSize(const duckdb::InputFile& file, std::string_view name,
               uint64_t size);

duckdb::shared_ptr<duckdb::InputFile> OpenInput(
  duckdb::FileSystem& fs, std::string_view root, std::string_view name,
  uint64_t size, duckdb::MappedFileAccess access);

std::unique_ptr<duckdb::BufferedFileWriter> OpenOutput(duckdb::FileSystem& fs,
                                                       std::string_view root,
                                                       std::string_view name);

std::unique_ptr<duckdb::BufferedFileWriter> PrepareOutput(FileTracker& tracker,
                                                          uint8_t kind);

duckdb::shared_ptr<duckdb::InputFile> CloseOutput(
  duckdb::BufferedFileWriter& out);

duckdb::shared_ptr<duckdb::InputFile> CloseOutput(
  duckdb::BufferedFileWriter& out, FileTracker& tracker, uint8_t kind);

class LazyOutput {
 public:
  explicit LazyOutput(uint8_t kind) noexcept : _kind{kind} {}

  void Prepare(FileTracker& tracker) noexcept {
    SDB_ASSERT(!_out);
    _tracker = &tracker;
  }

  bool Opened() const noexcept { return static_cast<bool>(_out); }
  uint64_t Position() const noexcept { return _out ? _out->Position() : 0; }

  duckdb::BufferedFileWriter& Get() {
    if (!_out) [[unlikely]] {
      Open();
    }
    return *_out;
  }

  duckdb::shared_ptr<duckdb::InputFile> Close();

 private:
  void Open();

  uint8_t _kind;
  FileTracker* _tracker = nullptr;
  std::unique_ptr<duckdb::BufferedFileWriter> _out;
};

class LazyStream final : public duckdb::WriteStream {
 public:
  explicit LazyStream(uint8_t kind) noexcept : _kind{kind} {}
  LazyStream(const LazyStream&) = delete;
  LazyStream& operator=(const LazyStream&) = delete;

  void Prepare(FileTracker& tracker) noexcept {
    SDB_ASSERT(!_out);
    _tracker = &tracker;
  }

  bool Opened() const noexcept { return static_cast<bool>(_out); }

  duckdb::shared_ptr<duckdb::InputFile> Close();
  void Reset() noexcept;

 private:
  void Overflow(duckdb::const_data_ptr_t buffer,
                duckdb::idx_t write_size) final;
  void Flush();

  uint8_t _kind;
  FileTracker* _tracker = nullptr;
  std::unique_ptr<duckdb::BufferedFileWriter> _out;
  std::unique_ptr<duckdb::data_t[]> _window;
};

}  // namespace irs::format_utils
