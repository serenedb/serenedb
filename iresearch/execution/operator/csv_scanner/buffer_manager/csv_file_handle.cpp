////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/execution/operator/csv_scanner/csv_file_handle.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/compressed_file_system.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_reader_options.hpp"
#include "iresearch/formats/copy_options.hpp"

namespace duckdb {

CSVFileHandle::CSVFileHandle(ClientContext& context_p,
                             std::unique_ptr<FileHandle> file_handle_p,
                             const OpenFileInfo& file_p,
                             const CSVReaderOptions& options)
  : compression_type(options.compression),
    context(context_p),
    file_handle(std::move(file_handle_p)),
    encoder(context_p, options.encoding, options.buffer_size_option.GetValue()),
    file(file_p),
    postgres_errors(options.copy_rules != nullptr) {
  can_seek = file_handle->CanSeek();
  on_disk_file = file_handle->OnDiskFile();
  file_size = file_handle->GetFileSize();
  is_pipe = file_handle->IsPipe();
  compression_type = file_handle->GetFileCompressionType();
}

std::unique_ptr<FileHandle> CSVFileHandle::OpenFileHandle(
  FileSystem& fs, Allocator& allocator, const OpenFileInfo& file,
  FileCompressionType compression, CachingMode caching_mode) {
  FileOpenFlags flags = FileFlags::FILE_FLAGS_READ |
                        FileFlags::FILE_FLAGS_PARALLEL_ACCESS |
                        std::move(compression);
  flags.SetCachingMode(caching_mode);
  auto file_handle = fs.OpenFile(file, flags);
  if (file_handle->CanSeek()) {
    file_handle->Reset();
  }
  return file_handle;
}

std::unique_ptr<CSVFileHandle> CSVFileHandle::OpenFile(
  ClientContext& context, const OpenFileInfo& file,
  const CSVReaderOptions& options, CachingMode caching_mode) {
  auto& fs = FileSystem::GetFileSystem(context);
  auto& allocator = BufferAllocator::Get(context);
  auto file_handle =
    OpenFileHandle(fs, allocator, file, options.compression, caching_mode);
  return std::make_unique<CSVFileHandle>(context, std::move(file_handle), file,
                                         options);
}

double CSVFileHandle::GetProgress() const {
  return static_cast<double>(file_handle->GetProgress());
}

bool CSVFileHandle::CanSeek() const { return can_seek; }

bool CSVFileHandle::OnDiskFile() const { return on_disk_file; }

void CSVFileHandle::Reset() {
  file_handle->Reset();
  encoder.Reset();
  finished = false;
  requested_bytes = 0;
}

void CSVFileHandle::IgnoreChecksums() {
  if (auto compressed = dynamic_cast<CompressedFile*>(file_handle.get())) {
    compressed->IgnoreChecksums();
  }
}

bool CSVFileHandle::IsPipe() const { return is_pipe; }

idx_t CSVFileHandle::FileSize() const { return file_size; }

bool CSVFileHandle::HasKnownBufferRanges() const {
  return compression_type == FileCompressionType::UNCOMPRESSED && can_seek &&
         !is_pipe && encoder.encoding_name == "utf-8";
}

bool CSVFileHandle::FinishedReading() const { return finished; }

idx_t CSVFileHandle::Read(void* buffer, idx_t nr_bytes) {
  // We avoid reading past the original size of the file for uncompressed files
  // in utf-8 encoding. This avoids reading the data that is written after
  // opening the file. This can be useful, for example when reading a duckdb log
  // file in csv format while logging is enabled
  if (HasKnownBufferRanges()) {
    nr_bytes =
      std::min<idx_t>(nr_bytes, file_size - file_handle->SeekPosition());
  }

  requested_bytes += nr_bytes;
  // if this is a plain file source OR we can seek we are not caching anything
  idx_t bytes_read = 0;
  if (encoder.encoding_name == "utf-8") {
    bytes_read =
      static_cast<idx_t>(file_handle->Read(context, buffer, nr_bytes));
  } else if (!postgres_errors) {
    bytes_read =
      encoder.Encode(*file_handle, static_cast<char*>(buffer), nr_bytes);
  } else {
    try {
      bytes_read =
        encoder.Encode(*file_handle, static_cast<char*>(buffer), nr_bytes);
    } catch (const InvalidInputException& ex) {
      const ErrorData error(ex);
      const auto reason = error.ExtraInfo().find("encoding_error");
      if (reason == error.ExtraInfo().end()) {
        throw;
      }
      ThrowCopyError("22021",
                     absl::StrCat("invalid byte sequence for encoding \"",
                                  CopyEncodingTitle(encoder.encoding_name),
                                  "\": ", reason->second));
    }
  }
  if (!finished) {
    finished = bytes_read == 0;
  }
  uncompressed_bytes_read.fetch_add(static_cast<idx_t>(bytes_read),
                                    std::memory_order_relaxed);
  return UnsafeNumericCast<idx_t>(bytes_read);
}

void CSVFileHandle::ReadAt(void* buffer, idx_t nr_bytes, idx_t position) {
  D_ASSERT(HasKnownBufferRanges());
  D_ASSERT(position + nr_bytes <= file_size);
  file_handle->Read(context, buffer, nr_bytes, position);
}

}  // namespace duckdb
