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

#include <optional>
#include <span>
#include <vector>

#include "iresearch/io/files/async_write_queue.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

class CompressedFile;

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

struct StreamData {
  // various buffers & pointers
  bool write = false;
  irs::TrackedArray<data_t> in_buff;
  irs::TrackedArray<data_t> out_buff;
  data_ptr_t out_buff_start = nullptr;
  data_ptr_t out_buff_end = nullptr;
  data_ptr_t out_buff_limit = nullptr;
  data_ptr_t in_buff_start = nullptr;
  data_ptr_t in_buff_end = nullptr;

  idx_t in_buf_size = 0;
  idx_t out_buf_size = 0;
};

struct StreamWrapper {
  virtual ~StreamWrapper() = default;

  virtual void Initialize(QueryContext context, CompressedFile& file,
                          bool write) = 0;
  virtual bool Read(StreamData& stream_data) = 0;
  virtual void FinalizeRead(StreamData&) {}
  virtual void Write(CompressedFile& file, StreamData& stream_data,
                     data_ptr_t buffer, int64_t nr_bytes);
  virtual void Close() = 0;
  void AbortWrite() { Close(); }
  virtual void IgnoreChecksums() {}
};

class CompressedFileSystem : public FileSystem {
 public:
  int64_t Read(FileHandle& handle, void* buffer, int64_t nr_bytes) override;
  int64_t Write(FileHandle& handle, void* buffer, int64_t nr_bytes) override;

  void Reset(FileHandle& handle) override;

  int64_t GetFileSize(FileHandle& handle) override;

  bool OnDiskFile(FileHandle& handle) override;
  bool CanSeek() override { return false; }
  void AbortFileWrite(FileHandle& handle) override;

  virtual std::unique_ptr<FileHandle> OpenCompressedFile(
    QueryContext context, std::unique_ptr<FileHandle> handle, bool write);

  //! The compression scheme provided by this filesystem, e.g. "gzip"
  virtual FileCompressionType GetCompressionType() = 0;
  //! Whether this filesystem can decompress the given file - used to
  //! auto-detect compression from the file name. Filesystems that do not
  //! override this do not participate in compression auto-detection.
  bool CanHandleFile(const std::string& fpath) override { return false; }

  virtual std::unique_ptr<StreamWrapper> CreateStream() = 0;
  virtual idx_t InBufferSize() = 0;
  virtual idx_t OutBufferSize() = 0;
  virtual std::unique_ptr<PiecedFile> CreatePieces(std::optional<int64_t>) {
    return nullptr;
  }
  virtual bool FindPieces(const_data_ptr_t, idx_t,
                          irs::TrackedVector<PieceSpan>&) {
    return false;
  }
  virtual std::unique_ptr<PieceDecompressor> CreateDecompressor() {
    return nullptr;
  }
};

enum class BlockCodec : uint8_t;

std::unique_ptr<StreamWrapper> CreateCodecStream(BlockCodec codec,
                                                 std::string name,
                                                 bool require_stream);
std::unique_ptr<PieceCompressor> CreateCodecPieceCompressor(BlockCodec codec,
                                                            int level,
                                                            bool whole_frames,
                                                            bool crc);

std::unique_ptr<PiecedFile> CreatePiecedFile(
  FileSystem& fs, const FileCompressionType& compression,
  const std::string& path, std::optional<int64_t> level);

class CompressedFile : public FileHandle {
 public:
  CompressedFile(CompressedFileSystem& fs,
                 std::unique_ptr<FileHandle>&& child_handle_p,
                 const std::string& path);
  ~CompressedFile() override;

  FileCompressionType GetFileCompressionType() final {
    return compressed_fs.GetCompressionType();
  }

  idx_t GetProgress() override {
    return compressed_bytes_consumed.load(std::memory_order_relaxed);
  }
  bool IsPipe() override { return child_handle->IsPipe(); }

  //! Whether the file is opened for reading or for writing
  bool write = false;
  CompressedFileSystem& compressed_fs;
  std::unique_ptr<FileHandle> child_handle;
  StreamData stream_data;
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
  void ResetStreamData();
  void WritePiece(const_data_ptr_t data, idx_t size, bool last);

  bool initialized = false;
  //! The number of compressed bytes read from the child handle
  idx_t compressed_bytes_read = 0;
  //! The number of compressed bytes consumed by the decompressor (for progress)
  std::atomic<idx_t> compressed_bytes_consumed{0};
  std::unique_ptr<StreamWrapper> stream_wrapper;
  std::unique_ptr<PiecedFile> pieced;
  std::unique_ptr<PieceCompressor> compressor;
  irs::TrackedArray<data_t> pending;
  idx_t pending_size = 0;
  CompressedPiece piece;
};

}  // namespace duckdb
