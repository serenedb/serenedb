//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/row_input.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/compressed_file_system.hpp"
#include "iresearch/common/query_context.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "iresearch/formats/block_codecs.hpp"
#include "iresearch/formats/row_ranges.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/formats/row_remote.hpp"
#include "iresearch/storage/statistics/node_statistics.hpp"

namespace duckdb {

inline unique_ptr<NodeStatistics> EstimateRows(idx_t file_size, idx_t bytes_per_row) {
	return make_uniq<NodeStatistics>(MaxValue<idx_t>(file_size / MaxValue<idx_t>(bytes_per_row, 1), 1));
}

class FileRowSource : public RowSource {
public:
	static constexpr idx_t STREAM_CHUNK_BYTES = idx_t(1) << 21;
	static constexpr idx_t STREAM_AHEAD_CHUNKS = 2;

	FileRowSource(CSVBufferManager &manager, idx_t size, optional_ptr<atomic<idx_t>> bytes_read,
	              TaskScheduler &scheduler);
	~FileRowSource() override;

	idx_t Read(char *data, idx_t count, idx_t offset) const override;
	bool Viewable() const override {
		return stream && in_order;
	}
	idx_t View(idx_t offset, idx_t want, vector<RowView> &views) const override;
	void Release(idx_t position) override;
	void IgnoreChecksums() override;
	optional_idx End() const override {
		return manager.KnownEnd();
	}

public:
	CSVBufferManager &manager;
	const idx_t size;
	optional_ptr<atomic<idx_t>> bytes_read;
	idx_t released = 0;
	bool in_order = false;

private:
	friend class StreamAheadTask;

	struct StreamChunk {
		idx_t offset;
		idx_t size;
		shared_ptr<RowBuffer> owner;
		const char *data;
	};

	void Produce() const;
	void ProduceAhead(idx_t until) const DUCKDB_REQUIRES(ahead_lock);
	void Restart(idx_t offset) const DUCKDB_REQUIRES(ahead_lock);

	const bool stream;
	TaskScheduler &scheduler;
	mutable annotated_mutex ahead_lock;
	mutable vector<StreamChunk> chunks DUCKDB_GUARDED_BY(ahead_lock);
	mutable idx_t first_chunk DUCKDB_GUARDED_BY(ahead_lock) = 0;
	mutable idx_t produced_to DUCKDB_GUARDED_BY(ahead_lock) = 0;
	mutable idx_t wanted_to DUCKDB_GUARDED_BY(ahead_lock) = 0;
	mutable bool started DUCKDB_GUARDED_BY(ahead_lock) = false;
	mutable bool producing DUCKDB_GUARDED_BY(ahead_lock) = false;
	mutable bool ended DUCKDB_GUARDED_BY(ahead_lock) = false;
	mutable ErrorData error DUCKDB_GUARDED_BY(ahead_lock);
	mutable unique_ptr<TaskExecutor> executor;
};

static constexpr idx_t MAPPED_FILE_MIN_BYTES = idx_t(1) << 21;

unique_ptr<MemoryMappedFile> MapForReading(ClientContext &context, const string &path, bool on_disk, idx_t size,
                                           idx_t tail);

class MemoryRowSource : public RowSource {
public:
	MemoryRowSource(shared_ptr<RowBuffer> buffer, const char *data, idx_t size);

	idx_t Read(char *data, idx_t count, idx_t offset) const override;
	optional_idx End() const override {
		return size;
	}
	RowMemory Memory() const override {
		return {buffer, data};
	}

private:
	shared_ptr<RowBuffer> buffer;
	const char *data;
	idx_t size;
};

class MappedRowSource : public RowSource {
public:
	static shared_ptr<MappedRowSource> Open(ClientContext &context, FileHandle &handle, const string &path, idx_t size);

	explicit MappedRowSource(shared_ptr<MemoryMappedFile> mapping, QueryContext context = QueryContext(),
	                         optional_ptr<FileHandle> handle = nullptr);

	idx_t Read(char *data, idx_t count, idx_t offset) const override;
	optional_idx End() const override {
		return size;
	}
	RowMemory Memory() const override {
		return {buffer, data};
	}
	void Want(idx_t begin, idx_t end) override;
	void ReadInPlace(idx_t begin, idx_t end) override;
	void Done(idx_t begin, idx_t end) override;
	const shared_ptr<MemoryMappedFile> &Mapping() const {
		return mapping;
	}

private:
	void Fetch(idx_t begin, idx_t end) const;
	void Report(idx_t begin, idx_t end) const;

	shared_ptr<MemoryMappedFile> mapping;
	QueryContext context;
	mutable optional_ptr<FileHandle> handle;
	shared_ptr<RowBuffer> buffer;
	const char *data;
	idx_t size;
	mutable atomic<idx_t> wanted_to {0};
	mutable atomic<idx_t> reported_to {0};
};

idx_t ReadFileToEnd(ClientContext &context, FileHandle &handle, const string &path, Allocator &allocator,
                    AllocatedData &data, idx_t padding, idx_t max_size = NumericLimits<idx_t>::Maximum());
shared_ptr<RowSource> ReadWholeFile(ClientContext &context, FileHandle &handle, const string &path);

class PiecedRowSource : public RowSource {
public:
	static shared_ptr<PiecedRowSource> Open(ClientContext &context, const string &path,
	                                        const FileCompressionType &compression, bool on_disk, idx_t size);
	PiecedRowSource(shared_ptr<MemoryMappedFile> mapping, CompressedFileSystem &compressed, vector<PieceSpan> pieces);

	idx_t Read(char *data, idx_t count, idx_t offset) const override;
	unique_ptr<RowSourceCursor> Cursor() override;
	idx_t PieceStart(idx_t offset) const override;
	optional_idx End() const override {
		return size;
	}
	idx_t Size() const {
		return size;
	}
	const vector<PieceSpan> &Pieces() const;
	idx_t PieceIndex(idx_t offset) const;

private:
	friend class PiecedRowCursor;

	shared_ptr<MemoryMappedFile> mapping;
	CompressedFileSystem &compressed;
	vector<PieceSpan> pieces;
	const_data_ptr_t data;
	idx_t size;
	mutable BlockCodecPool<PieceDecompressor> decompressors;
};

class RowInput {
public:
	static constexpr idx_t HOST_STREAM_BYTES = 1 << 21;
	static constexpr idx_t STREAM_BYTES = 1 << 23;

	static idx_t StreamBytes(bool host_stream) {
		return host_stream ? HOST_STREAM_BYTES : STREAM_BYTES;
	}

	RowInput(ClientContext &context, CSVBufferManager &manager, const string &path, bool utf8,
	         optional_ptr<atomic<idx_t>> bytes_read);

	static shared_ptr<RowSource> HostStream(ClientContext &context, const CSVFileHandle &handle, const string &path,
	                                        bool utf8);

	RowSource &Rows() const {
		if (host_stream) {
			return *host_stream;
		}
		if (pieced) {
			return *pieced;
		}
		if (mapped) {
			return *mapped;
		}
		if (remote) {
			return *remote;
		}
		return *file;
	}
	void ReadInOrder() {
		if (file) {
			file->in_order = true;
		}
	}

public:
	shared_ptr<RowSource> host_stream;
	shared_ptr<PiecedRowSource> pieced;
	shared_ptr<MappedRowSource> mapped;
	shared_ptr<RemoteRowSource> remote;
	unique_ptr<FileRowSource> file;
	bool stream;
	idx_t size;
};

class ScanFile {
public:
	ScanFile(ClientContext &context, OpenFileInfo file, shared_ptr<CSVBufferManager> manager);

	const string &Path() const {
		return file.path;
	}
	RowSource &Rows() const {
		return input->Rows();
	}
	bool Stream() const {
		return input->stream;
	}
	bool HostStream() const {
		return input->host_stream != nullptr;
	}
	idx_t Size() const {
		return input->size;
	}
	idx_t FileSize() const;
	void ReadInOrder();
	void Consume(idx_t bytes) {
		consumed += bytes;
	}
	void Rewind() {
		consumed = 0;
	}
	double Progress() const;

public:
	OpenFileInfo file;
	idx_t skipped = 0;

private:
	shared_ptr<CSVBufferManager> manager;
	unique_ptr<RowInput> input;
	atomic<idx_t> consumed {0};
};

} // namespace duckdb
