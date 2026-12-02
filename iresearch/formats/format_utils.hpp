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
#include <duckdb/common/serializer/buffered_file_writer.hpp>
#include <duckdb/common/serializer/serialization_traits.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/store/storage.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs::format_utils {

inline constexpr uint64_t kFooterCrcLen = sizeof(uint32_t);

inline constexpr duckdb::field_id_t kMetaFieldPacked =
  duckdb::MESSAGE_TERMINATOR_FIELD_ID - 1;

inline constexpr duckdb::field_id_t kSegmentFileStreams = 0;
inline constexpr duckdb::field_id_t kSegmentFileColumns = 1;
inline constexpr duckdb::field_id_t kSegmentFileIndex = 2;

inline constexpr duckdb::field_id_t kStreamKind = 0;
inline constexpr duckdb::field_id_t kStreamField = 1;
inline constexpr duckdb::field_id_t kStreamSize = 2;
inline constexpr duckdb::field_id_t kStreamChunks = 3;

struct Footer {
  uint64_t data_len = 0;
  uint32_t data_expected_crc32c = 0;
};

using FooterWriter = absl::FunctionRef<void(duckdb::BinarySerializer&)>;
using FooterReader =
  absl::FunctionRef<void(duckdb::BinaryDeserializer&, uint64_t)>;

uint32_t WriteFooter(duckdb::BufferedFileWriter& out, FooterWriter write);

uint32_t WriteFooter(duckdb::BufferedFileWriter& out, FooterWriter write,
                     uint32_t data_crc32c);

Footer ReadFooter(const duckdb::InputFile& file, std::string_view name,
                  FileSizes sizes, FooterReader read);

struct SegmentFileMeta {
  std::vector<StreamChunks> streams;
  std::string columns;
  std::string index;
  uint32_t data_crc32c = 0;
};

std::string WriteMetaBlob(FooterWriter write);

void ReadMetaBlob(std::string_view name, std::string_view blob,
                  absl::FunctionRef<void(duckdb::BinaryDeserializer&)> read);

uint32_t WriteSegmentFile(duckdb::BufferedFileWriter& out, uint32_t data_crc32c,
                          std::span<const StreamChunks> streams,
                          std::string_view columns, std::string_view index);

SegmentFileMeta ReadSegmentFile(const duckdb::InputFile& file,
                                std::string_view name, FileSizes sizes);

std::unique_ptr<duckdb::BufferedFileWriter> OpenOutput(duckdb::FileSystem& fs,
                                                       std::string_view root,
                                                       std::string_view name);

duckdb::shared_ptr<duckdb::InputFile> CloseOutput(
  duckdb::BufferedFileWriter& out);

class LazyOutput {
 public:
  explicit LazyOutput(StreamKind kind) noexcept : _key{.kind = kind} {}

  void Prepare(FileTracker& tracker) noexcept {
    SDB_ASSERT(!_out);
    _tracker = &tracker;
  }
  void SetField(field_id field) noexcept {
    SDB_ASSERT(!_out);
    _key.field = field;
  }

  const StreamKey& Key() const noexcept { return _key; }
  bool Opened() const noexcept { return static_cast<bool>(_out); }
  uint64_t Position() const noexcept { return _out ? _out->Position() : 0; }

  duckdb::BufferedFileWriter& Get() {
    if (!_out) [[unlikely]] {
      Open();
    }
    return *_out;
  }

  void Close();

 private:
  void Open();

  StreamKey _key;
  FileTracker* _tracker = nullptr;
  std::unique_ptr<duckdb::BufferedFileWriter> _out;
};

}  // namespace irs::format_utils
