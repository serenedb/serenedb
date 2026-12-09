//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/copy_file_writer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/compressed_file_system.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/serializer/async_file_writer.hpp"
#include "iresearch/function/copy_function.hpp"

#include <exception>
#include <span>

namespace duckdb {

class CopyFileWriter {
public:
	static constexpr idx_t MAX_QUEUED_BYTES = idx_t(32) << 20;

	class Batch final : public WriteStream {
	public:
		explicit Batch(CopyFileWriter &writer);
		Batch(const Batch &) = delete;
		Batch &operator=(const Batch &) = delete;
		~Batch() override;

		using WriteStream::WriteData;
		void WriteData(unique_ptr<AsyncWritePayload> payload);
		idx_t GetTotalWritten() const {
			return writer.written.load(std::memory_order_relaxed);
		}
		void Finish();

	protected:
		void Overflow(const_data_ptr_t buffer, idx_t write_size) override;

	private:
		[[noreturn]] void Fail();

		CopyFileWriter &writer;
		unique_lock<mutex> guard;
		unique_ptr<AsyncFileWriter::BatchGuard> file_batch;
	};

	CopyFileWriter(ClientContext &context, const string &path, const FileCompressionType &compression, string separator,
	               optional<int64_t> level = nullopt, bool async_local_writes = false);
	CopyFileWriter(ClientContext &context, FileSystem &fs, const string &path, const FileCompressionType &compression,
	               string separator, optional<int64_t> level = nullopt, bool async_local_writes = false);
	~CopyFileWriter();

	bool Pieced() const {
		return pieced != nullptr;
	}
	void WriteFrame(const_data_ptr_t data, idx_t size);
	unique_ptr<CompressedPiece> Compress(std::span<const std::span<const data_t>> rows,
	                                     unique_ptr<PieceCompressor> &compressor) const;
	void WriteRows(unique_ptr<CompressedPiece> rows);
	void WriteRows(vector<unique_ptr<AsyncWritePayload>> rows);
	void WriteRows(const_data_ptr_t data, idx_t size);
	void WriteRows(const_data_ptr_t data, idx_t size, unique_ptr<PieceCompressor> &rows_compressor);
	Batch StartBatch() {
		return Batch(*this);
	}
	bool OverwritesInPlace();
	void Overwrite(const_data_ptr_t data, idx_t size, idx_t offset);
	idx_t FileSize();
	void SetWrittenStatistics(CopyFunctionFileStatistics &statistics) {
		written_stats = statistics;
	}
	optional_ptr<CopyFunctionFileStatistics> WrittenStatistics() const {
		return written_stats;
	}
	void AddRows(idx_t count) {
		rows.fetch_add(count, std::memory_order_relaxed);
	}
	idx_t Close();

private:
	void AwaitIdle();
	void Separate();
	void Enqueue(unique_ptr<AsyncWritePayload> payload);
	void EnqueueBytes(const_data_ptr_t data, idx_t size);
	void EnqueuePiece(unique_ptr<CompressedPiece> piece);
	void Drain(unique_lock<mutex> &guard);
	void Write(unique_lock<mutex> &guard, const_data_ptr_t data, idx_t size);

	mutex lock;
	const unique_ptr<PiecedFile> pieced;
	const bool stream_compressed;
	unique_ptr<AsyncFileWriter> file;
	unique_ptr<PieceCompressor> compressor;
	unique_ptr<CompressedPiece> separator_piece;
	const string separator;
	vector<unique_ptr<AsyncWritePayload>> queued;
	idx_t queued_bytes = 0;
	atomic<idx_t> written {0};
	atomic<idx_t> rows {0};
	optional_ptr<CopyFunctionFileStatistics> written_stats;
	bool writing = false;
	bool wrote_rows = false;
	std::exception_ptr error;
};

class CopyFileGlobalState : public GlobalFunctionData {
public:
	virtual CopyFileWriter &File() = 0;
	virtual void SetWrittenStatistics(CopyFunctionFileStatistics &statistics) {
		File().SetWrittenStatistics(statistics);
	}
};

void SetCopyFileCallbacks(CopyFunction &function);

} // namespace duckdb
