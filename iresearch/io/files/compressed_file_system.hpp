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

#pragma once

#include <absl/functional/function_ref.h>

#include <optional>
#include <span>
#include <vector>

#include "iresearch/io/files/async_write_queue.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

class CompressedPiece : public AsyncWritePayload {
 public:
  data_ptr_t Ptr() override { return data.get(); }
  idx_t Size() const override { return size; }
  data_ptr_t Reserve(idx_t count);

  AllocatedData data;
  idx_t size = 0;
  idx_t input_size = 0;
  uint32_t input_crc = 0;
  bool last = false;
};

class PieceCompressor {
 public:
  virtual ~PieceCompressor() = default;
  virtual void Compress(std::span<const std::span<const data_t>> inputs,
                        bool last, CompressedPiece& piece) = 0;
  void Compress(const_data_ptr_t data, idx_t size, CompressedPiece& piece,
                bool last = false);
};

class PiecedFile {
 public:
  virtual ~PiecedFile() = default;
  virtual std::unique_ptr<PieceCompressor> CreateCompressor() const = 0;
  virtual std::string Head() const { return std::string(); }
  virtual void Append(const CompressedPiece&) {}
  virtual std::string Tail() const { return std::string(); }
};

struct PieceSpan {
  idx_t offset = 0;
  idx_t size = 0;
  idx_t output_offset = 0;
  idx_t output_size = 0;
};

class PieceDecompressor {
 public:
  virtual ~PieceDecompressor() = default;
  virtual void DecompressAll(const_data_ptr_t piece, const PieceSpan& span,
                             data_ptr_t out) = 0;
  virtual void Begin(const_data_ptr_t piece, const PieceSpan& span) = 0;
  virtual void Continue(data_ptr_t out, idx_t count) = 0;
};

class CompressedFileSystem : public FileSystem {
 public:
  FileMetadata Stats(FileHandle& handle) override;
  timestamp_t GetLastModifiedTime(FileHandle& handle) override;
  int64_t Read(FileHandle& handle, void* buffer, int64_t nr_bytes) override;
  int64_t Write(FileHandle& handle, void* buffer, int64_t nr_bytes) override;

  void Reset(FileHandle& handle) override;

  int64_t GetFileSize(FileHandle& handle) override;

  bool OnDiskFile(FileHandle& handle) override;
  void AbortFileWrite(FileHandle& handle) override;

  //! The compression scheme provided by this filesystem, e.g. "gzip"
  virtual FileCompressionType GetCompressionType() = 0;
  virtual BlockCodec GetStreamCodec() const;
  //! Whether this filesystem can decompress the given file - used to
  //! auto-detect compression from the file name. Filesystems that do not
  //! override this do not participate in compression auto-detection.
  bool CanHandleFile(const std::string& fpath) override { return false; }

  virtual idx_t InBufferSize() = 0;
  virtual idx_t OutBufferSize() = 0;
  virtual std::unique_ptr<PiecedFile> CreatePieces(std::optional<int64_t>) {
    return nullptr;
  }
  virtual bool FindPieces(const_data_ptr_t, idx_t, std::vector<PieceSpan>&) {
    return false;
  }
  virtual std::unique_ptr<PieceDecompressor> CreateDecompressor() {
    return nullptr;
  }
};

class FileStreamDecoder {
 public:
  static constexpr size_t SIGNATURE_SIZE = 4;
  static FileCompressionType Verify(const FileCompressionType& candidate,
                                    idx_t size,
                                    absl::FunctionRef<void(char*, idx_t)> read);
  static FileCompressionType Detect(std::string_view prefix, bool at_eof,
                                    const FileCompressionType& candidate);
  explicit FileStreamDecoder(std::string_view path) : path(path) {}
  void Start(CompressedFileSystem& fs);
  void Start(const FileCompressionType& type, FileSystem& registry);
  bool Detecting() const { return registry != nullptr; }
  std::string_view Probe(
    std::string_view& input,
    const FileCompressionType& candidate = FileCompressionType::AUTO_DETECT);
  size_t ProbeSize() const { return sizeof(prefix) - size; }
  bool IsCompressed() const { return decoder.has_value(); }
  bool HasInput(std::string_view input) const {
    return !input.empty() || !buffered.empty() || drain;
  }
  idx_t Decode(std::string_view& input, std::span<char> output);
  std::string_view Finish() const;
  void IgnoreChecksums() { decoder->IgnoreChecksums(); }

 private:
  std::optional<BlockStreamDecoder> decoder;
  std::string name;
  std::string_view path;
  std::string_view buffered;
  char prefix[SIGNATURE_SIZE];
  uint8_t size = 0;
  optional_ptr<FileSystem> registry;
  bool drain = false;
};

std::unique_ptr<PieceCompressor> CreateCodecPieceCompressor(BlockCodec codec,
                                                            int level,
                                                            bool whole_frames,
                                                            bool crc);

std::unique_ptr<PiecedFile> CreatePiecedFile(
  FileSystem& fs, const FileCompressionType& compression,
  const std::string& path, std::optional<int64_t> level);

class FileStreamReader {
 public:
  FileStreamReader(CompressedFileSystem& fs, std::string_view path);
  FileStreamReader(FileSystem& codecs, std::string_view path,
                   FileCompressionType candidate);
  int64_t Read(QueryContext context, FileHandle& child, void* buffer,
               int64_t remaining, std::atomic<idx_t>* progress = nullptr);
  FileStreamDecoder decoder;

 private:
  FileCompressionType candidate;
  idx_t input_size;
  idx_t output_size;
  std::unique_ptr<char[]> input;
  std::unique_ptr<char[]> output;
  std::string_view encoded;
  std::string_view decoded;
  idx_t bytes_read = 0;
  bool eof = false;
};

class CompressedFile : public FileHandle {
 public:
  CompressedFile(CompressedFileSystem& fs,
                 std::unique_ptr<FileHandle>&& child_handle_p);
  ~CompressedFile() override;

  idx_t GetProgress() override {
    return compressed_bytes_consumed.load(std::memory_order_relaxed);
  }
  bool IsPipe() override { return child_handle->IsPipe(); }
  bool IsAnonymousInput() const override {
    return child_handle->IsAnonymousInput();
  }

  //! Whether the file is opened for reading or for writing
  bool write = false;
  CompressedFileSystem& compressed_fs;
  std::unique_ptr<FileHandle> child_handle;
  //! The query context, used to attribute the (compressed) on-disk I/O of the
  //! child handle to the query
  QueryContext context;
  bool ignore_checksums = false;

 public:
  void Initialize(QueryContext context, bool write);
  int64_t ReadData(void* buffer, int64_t nr_bytes);
  int64_t WriteData(data_ptr_t buffer, int64_t nr_bytes);
  void Close() override;
  void AbortCompressedWrite();
  void IgnoreChecksums();

  static constexpr idx_t PIECE_BYTES = idx_t(1) << 20;

 private:
  void Clear();  // for Initialize re-use to support FS.Reset()
  void WritePiece(const_data_ptr_t data, idx_t size, bool last);

  bool initialized = false;
  //! The number of compressed bytes consumed by the decompressor (for progress)
  std::atomic<idx_t> compressed_bytes_consumed{0};
  std::unique_ptr<FileStreamReader> reader;
  std::unique_ptr<PiecedFile> pieced;
  std::unique_ptr<PieceCompressor> compressor;
  std::unique_ptr<data_t[]> pending;
  idx_t pending_size = 0;
  CompressedPiece piece;
};

template<typename FS>
class CodecFileSystem : public CompressedFileSystem {
  struct Holder {
    FS fs;
  };
  class File final : private Holder, public CompressedFile {
   public:
    explicit File(std::unique_ptr<FileHandle>&& child)
      : CompressedFile(this->fs, std::move(child)) {}
    FileCompressionType GetFileCompressionType() override {
      return this->fs.GetCompressionType();
    }
  };

 public:
  std::unique_ptr<FileHandle> OpenCompressedFile(
    QueryContext context, std::unique_ptr<FileHandle> handle,
    bool write) override {
    try {
      auto file = std::make_unique<File>(std::move(handle));
      file->Initialize(context, write);
      return file;
    } catch (...) {
      if (handle) {
        try {
          handle->AbortWrite();
        } catch (...) {  // NOLINT
        }
      }
      throw;
    }
  }
};

}  // namespace duckdb
