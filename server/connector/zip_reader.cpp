////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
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
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "connector/zip_reader.hpp"

#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <mz.h>
#include <mz_strm.h>
#include <mz_strm_buf.h>
#include <mz_zip.h>
#include <sys/stat.h>

#include <algorithm>
#include <exception>
#include <string>

#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace sdb::connector::zip {
namespace {

struct EntryInfo {
  uint64_t size;
  uint64_t compressed_size;
  uint64_t data_offset;
  uint32_t crc;
  uint16_t method;
};

EntryInfo FindEntry(Source& source, std::string_view member);

constexpr size_t kChunk = 64 * 1024;

void InvalidException(const char* message) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG(message));
}

void CheckRange(uint64_t offset, uint64_t length, uint64_t end) {
  if (offset > end || length > end - offset) {
    InvalidException("ZIP range exceeds file bounds");
  }
}

void ValidateZipMemberName(std::string_view name) {
  if (name.empty() || name.front() == '/' || name.find('\0') != name.npos ||
      name.find('\\') != name.npos || name.find(':') != name.npos) {
    InvalidException("Unsafe or unsupported ZIP member name");
  }

  bool has_component = false;

  while (!name.empty()) {
    const auto slash = name.find('/');
    const auto part = name.substr(0, slash);

    if (part == "..") {
      InvalidException("ZIP member traversal is not allowed");
    }

    has_component |= !part.empty() && part != ".";

    if (slash == name.npos) {
      break;
    }

    name.remove_prefix(slash + 1);
  }

  if (!has_component) {
    InvalidException("Empty ZIP member name");
  }
}

std::string NormalizeZipMemberName(std::string_view name) {
  ValidateZipMemberName(name);
  std::string result;

  while (!name.empty()) {
    auto slash = name.find('/');
    auto part = name.substr(0, slash);

    if (!part.empty() && part != ".") {
      if (!result.empty()) {
        result += '/';
      }
      result.append(part);
    }

    if (slash == name.npos) {
      break;
    }

    name.remove_prefix(slash + 1);
  }

  return result;
}

}  // namespace

Path ParsePath(std::string_view path) {
  if (!path.starts_with("zip://")) {
    InvalidException("ZIP path must start with zip://");
  }

  path.remove_prefix(6);

  if (path.find_first_of("*?[") != path.npos) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("ZIP glob patterns are not supported yet"));
  }

  const auto split = path.find(".zip");
  if (split == path.npos || split + 4 >= path.size() ||
      path[split + 4] != '/') {
    InvalidException("Expected zip://archive.zip/member path");
  }

  Path result{path.substr(0, split + 4), path.substr(split + 5)};

  if (result.archive.find(':') != path.npos ||
      result.archive.find('\0') != path.npos ||
      result.archive.find('\\') != path.npos ||
      result.archive.starts_with("//")) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("ZIP supports only local archive files"));
  }

  if (result.member.empty() || result.member.back() == '/') {
    InvalidException(
      "ZIP path must select one file, not an archive or directory");
  }

  ValidateZipMemberName(result.member);

  return result;
}

MemberReader::MemberReader(Source& source, std::string_view member)
  : _source{source} {
  const auto entry = FindEntry(source, member);
  _size = entry.size;
  _compressed_size = entry.compressed_size;
  _data_offset = entry.data_offset;
  _expected_crc = entry.crc;
  _method = entry.method;
}

MemberReader::~MemberReader() noexcept { Stop(); }

namespace {

// Adapts positional reads to minizip's seekable C stream
struct SourceStream : mz_stream {
  explicit SourceStream(Source& source)
    : mz_stream{&kMethods, nullptr}, source{source}, size{source.Size()} {
    if (size > INT64_MAX) {
      InvalidException("ZIP archive exceeds supported range");
    }
  }

  static SourceStream& From(void* stream) {
    return *static_cast<SourceStream*>(static_cast<mz_stream*>(stream));
  }

  static int32_t Read(void* stream, void* output, int32_t count) {
    auto& self = From(stream);
    if (self.error || count < 0) {
      return MZ_READ_ERROR;
    }

    const auto length = std::min<uint64_t>(count, self.size - self.position);
    if (length) {
      try {
        self.source.ReadAt(self.position, {static_cast<std::byte*>(output),
                                           static_cast<size_t>(length)});
      } catch (...) {
        self.error = std::current_exception();
        return MZ_READ_ERROR;
      }
      self.position += length;
    }
    return static_cast<int32_t>(length);
  }

  static int32_t Seek(void* stream, int64_t offset, int32_t origin) {
    auto& self = From(stream);
    int64_t base = 0;
    switch (origin) {
      case MZ_SEEK_CUR:
        base = self.position;
        break;
      case MZ_SEEK_END:
        base = static_cast<int64_t>(self.size);
        break;
      case MZ_SEEK_SET:
        break;
      default:
        return MZ_SEEK_ERROR;
    }
    if (offset < -base || offset > static_cast<int64_t>(self.size) - base) {
      return MZ_SEEK_ERROR;
    }
    self.position = base + offset;
    return MZ_OK;
  }

  void Check(int32_t status) const {
    if (error) {
      std::rethrow_exception(error);
    }
    if (status == MZ_MEM_ERROR) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                      ERR_MSG("ZIP metadata allocation failed"));
    }
    if (status != MZ_OK) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_IO_ERROR),
        ERR_MSG("Invalid ZIP archive (minizip error ", status, ")"));
    }
  }

  static mz_stream_vtbl kMethods;
  Source& source;
  uint64_t size;
  int64_t position = 0;
  std::exception_ptr error;
};

mz_stream_vtbl SourceStream::kMethods{
  .open = [](void*, const char*, int32_t) { return MZ_OK; },
  .is_open = [](void*) { return MZ_OK; },
  .read = Read,
  .tell = [](void* stream) { return From(stream).position; },
  .seek = Seek,
  .error =
    [](void* stream) { return From(stream).error ? MZ_READ_ERROR : MZ_OK; }};

// minizip's descriptor reader requires a signature. ZIP also permits omitting
// it
void CheckDescriptor(Source& source, const EntryInfo& entry, bool zip64,
                     uint64_t directory_offset) {
  constexpr uint32_t kSignature = 0x08074b50;
  const size_t width = zip64 ? sizeof(uint64_t) : sizeof(uint32_t);
  const size_t length = sizeof(uint32_t) + 2 * width;
  const auto offset = entry.data_offset + entry.compressed_size;
  CheckRange(offset, length, directory_offset);

  std::array<std::byte, 24> bytes;
  const auto available =
    std::min<uint64_t>(bytes.size(), directory_offset - offset);
  source.ReadAt(offset, std::span{bytes}.first(available));

  const auto read_size = [&](const std::byte* ptr) -> uint64_t {
    return zip64 ? absl::little_endian::Load64(ptr)
                 : absl::little_endian::Load32(ptr);
  };

  const auto matches = [&](size_t prefix) {
    const auto* crc = bytes.data() + prefix;
    const auto* sizes = crc + sizeof(uint32_t);
    return prefix + length <= available &&
           absl::little_endian::Load32(crc) == entry.crc &&
           read_size(sizes) == entry.compressed_size &&
           read_size(sizes + width) == entry.size;
  };

  if (!matches(0) &&
      !(absl::little_endian::Load32(bytes.data()) == kSignature &&
        matches(sizeof(kSignature)))) {
    InvalidException("ZIP data descriptor disagrees with central directory");
  }
}

// Finds a unique normalized match while retaining only its directory position
EntryInfo FindEntry(Source& source, std::string_view member) {
  // 0. Checks and variables
  source.Check();

  const auto wanted = NormalizeZipMemberName(member);
  SourceStream input{source};

  // 1. Open the archive through a buffered minizip-ng stream
  void* buffered = mz_stream_buffered_create();

  absl::Cleanup free_buffer = [&] { mz_stream_buffered_delete(&buffered); };

  void* zip = mz_zip_create();
  absl::Cleanup close_zip = [&] {
    mz_zip_close(zip);
    mz_zip_delete(&zip);
  };
  if (!buffered || !zip) {
    input.Check(MZ_MEM_ERROR);
  }

  mz_stream_set_base(buffered, static_cast<mz_stream*>(&input));
  input.Check(mz_stream_open(buffered, nullptr, MZ_OPEN_MODE_READ));
  input.Check(mz_zip_open(zip, buffered, MZ_OPEN_MODE_READ));

  // 2. Check the archive disk and locate the central directory
  uint32_t archive_part_number = 0;
  input.Check(mz_zip_get_disk_number_with_cd(zip, &archive_part_number));
  if (archive_part_number) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Multi-disk ZIP is not supported"));
  }

  uint64_t declared_entry_count = 0;
  input.Check(mz_zip_get_number_entry(zip, &declared_entry_count));
  auto next_entry_status = mz_zip_goto_first_entry(zip);
  const auto directory_offset = mz_zip_get_entry(zip);

  // 3. Scan for the requested name and reject a second normalized match
  int64_t selected_entry_offset = -1;
  mz_zip_file* info = nullptr;
  uint64_t scanned_files = 0;
  while (next_entry_status == MZ_OK && scanned_files < declared_entry_count) {
    source.Check();
    input.Check(mz_zip_entry_get_info(zip, &info));
    const auto file_name =
      NormalizeZipMemberName({info->filename, info->filename_size});
    const auto file_type = (info->external_fa >> 16) & S_IFMT;
    if (file_type && file_type != S_IFREG && file_type != S_IFDIR) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("ZIP symlink and special entries are not supported"));
    }
    if (info->disk_number) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Multi-disk ZIP is not supported"));
    }
    if (file_name == wanted) {
      if (selected_entry_offset >= 0) {
        InvalidException("Duplicate ZIP name or file/directory conflict");
      }
      selected_entry_offset = mz_zip_get_entry(zip);
    }
    ++scanned_files;
    next_entry_status = mz_zip_goto_next_entry(zip);
  }

  input.Check(next_entry_status == MZ_END_OF_LIST ? MZ_OK : next_entry_status);
  if (scanned_files != declared_entry_count ||
      next_entry_status != MZ_END_OF_LIST) {
    InvalidException("Invalid ZIP entry count");
  }
  if (selected_entry_offset < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FILE),
                    ERR_MSG("ZIP member not found"));
  }

  // 4. Go to the match and check its type, flags, and compression method
  input.Check(mz_zip_goto_entry(zip, selected_entry_offset));
  input.Check(mz_zip_entry_get_info(zip, &info));
  if (mz_zip_entry_is_dir(zip) == MZ_OK || (info->external_fa & 0x10)) {
    InvalidException("ZIP member is a directory");
  }

  constexpr uint16_t kPatchedData = 1 << 5;
  constexpr uint16_t kStrongEncryption = 1 << 6;
  if (info->flag & (MZ_ZIP_FLAG_ENCRYPTED | kPatchedData | kStrongEncryption |
                    MZ_ZIP_FLAG_MASK_LOCAL_INFO)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Encrypted or patched ZIP entries are not supported"));
  }
  if (info->compression_method != kStore &&
      info->compression_method != kDeflate) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Unsupported ZIP compression method"));
  }

  // 5. Open the member in raw mode and verify its local header
  input.Check(mz_zip_entry_read_open(zip, 1, nullptr));
  mz_zip_file* local = nullptr;
  input.Check(mz_zip_entry_get_local_info(zip, &local));
  const bool descriptor = info->flag & MZ_ZIP_FLAG_DATA_DESCRIPTOR;
  const auto agrees = [descriptor](auto local_value, auto central_value) {
    return local_value == central_value || (descriptor && local_value == 0);
  };
  if (local->flag != info->flag ||
      local->compression_method != info->compression_method ||
      std::string_view{local->filename, local->filename_size} !=
        std::string_view{info->filename, info->filename_size} ||
      !agrees(local->crc, info->crc) ||
      !agrees(local->compressed_size, info->compressed_size) ||
      !agrees(local->uncompressed_size, info->uncompressed_size)) {
    InvalidException("ZIP local header disagrees with central directory");
  }

  // 6. Record the payload offset and verify its bounds and data descriptor
  EntryInfo entry{static_cast<uint64_t>(info->uncompressed_size),
                  static_cast<uint64_t>(info->compressed_size),
                  static_cast<uint64_t>(mz_stream_tell(buffered)), info->crc,
                  info->compression_method};
  CheckRange(entry.data_offset, entry.compressed_size, directory_offset);
  if (entry.method == kStore && entry.size != entry.compressed_size) {
    InvalidException("Stored ZIP member has inconsistent sizes");
  }
  if (descriptor) {
    const bool is_zip64 =
      mz_zip_extrafield_contains(local->extrafield, local->extrafield_size,
                                 MZ_ZIP_EXTENSION_ZIP64, nullptr) == MZ_OK ||
      entry.size >= UINT32_MAX || entry.compressed_size >= UINT32_MAX;
    CheckDescriptor(source, entry, is_zip64, directory_offset);
  }
  return entry;
}

}  // namespace

void MemberReader::Stop() noexcept {
  if (_started) {
    inflateEnd(&_stream);
    _started = false;
  }
}

void MemberReader::Start() {
  Stop();
  _input.resize(kChunk);
  _discard.resize(kChunk);
  _stream = {};
  const int status = inflateInit2(&_stream, -MAX_WBITS);

  if (status != Z_OK) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                    ERR_MSG("ZIP decoder allocation failed"));
  }

  _started = true;
  _decoded = 0;
  _loaded = 0;
  _crc = 0;
  _ended = false;
}

void MemberReader::CheckState() {
  if (_failed) {
    InvalidException("ZIP reader is in failed state; reopen the file");
  }

  _source.Check();
}

// Decompresses DEFLATE data into output, producing at most kChunk bytes per
// call
size_t MemberReader::Inflate(std::span<std::byte> output) {
  _source.Check();

  // 1. Prepare data for decompression
  if (!_stream.avail_in && _loaded < _compressed_size) {
    const auto count = std::min<uint64_t>(kChunk, _compressed_size - _loaded);
    _source.ReadAt(_data_offset + _loaded, std::span{_input}.first(count));
    _loaded += count;
    _stream.next_in = reinterpret_cast<Bytef*>(_input.data());
    _stream.avail_in = count;
  }

  const auto count = std::min(output.size(), kChunk);
  _stream.next_out = reinterpret_cast<Bytef*>(output.data());
  _stream.avail_out = count;

  // 2. Decompress using zlib and check the result
  const auto status = inflate(&_stream, Z_NO_FLUSH);

  if (status == Z_MEM_ERROR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                    ERR_MSG("ZIP decoder allocation failed"));
  }

  if (status != Z_OK && status != Z_STREAM_END) {
    InvalidException("Invalid or truncated ZIP DEFLATE stream");
  }

  const size_t produced = count - _stream.avail_out;
  if (produced > _size - _decoded) {
    InvalidException("ZIP decompressed size exceeds declared size");
  }

  _decoded += produced;
  _crc = crc32(_crc, reinterpret_cast<const Bytef*>(output.data()), produced);
  _ended = status == Z_STREAM_END;

  if (_ended &&
      (_decoded != _size || _loaded - _stream.avail_in != _compressed_size ||
       _crc != _expected_crc)) {
    InvalidException("ZIP stream size or CRC mismatch");
  }

  return produced;
}

// Fills output with uncompressed data in portions of at most kChunk bytes
size_t MemberReader::ReadStored(std::span<std::byte> output) {
  if (_position != _crc_position) {
    _crc_valid = false;
  }

  size_t done = 0;
  while (done < output.size()) {
    _source.Check();
    auto part = output.subspan(done, std::min(kChunk, output.size() - done));
    _source.ReadAt(_data_offset + _position + done, part);

    if (_crc_valid) {
      _crc =
        crc32(_crc, reinterpret_cast<const Bytef*>(part.data()), part.size());
      _crc_position += part.size();
    }

    done += part.size();
  }

  return done;
}

void MemberReader::Advance(uint64_t target) {
  if (!_started || target < _decoded) {
    Start();
  }

  while (_decoded < target) {
    const auto count = std::min<uint64_t>(_discard.size(), target - _decoded);
    Inflate(std::span{_discard}.first(count));
  }
}

void MemberReader::Finish() {
  if (_method == kDeflate && !_ended) {
    std::array<std::byte, 1> probe;
    while (!_ended) {
      Inflate(probe);
    }
  } else if (_method == kStore && _crc_valid && _crc != _expected_crc) {
    InvalidException("ZIP CRC mismatch");
  }
}

// Reads member data at the current position and advances it by the bytes read
size_t MemberReader::Read(std::span<std::byte> output) {
  try {
    CheckState();

    if (output.empty()) {
      return 0;
    }

    size_t count = std::min<uint64_t>(output.size(), _size - _position);

    if (_method == kDeflate) {
      Advance(_position);
      size_t done = 0;

      while (done < count) {
        done += Inflate(output.subspan(done, count - done));
      }
    } else {
      count = ReadStored(output.first(count));
    }

    _position += count;
    if (_position == _size) {
      Finish();
    }

    return count;
  } catch (...) {
    _failed = true;
    throw;
  }
}

void MemberReader::Seek(uint64_t offset) {
  CheckState();
  CheckRange(offset, 0, _size);
  _position = offset;

  if (!offset && _method == kStore) {
    _crc_position = 0;
    _crc_valid = true;
    _crc = 0;
  }
}

void MemberReader::ReadAt(uint64_t offset, std::span<std::byte> output) {
  CheckRange(offset, output.size(), _size);
  Seek(offset);
  Read(output);
}

}  // namespace sdb::connector::zip
