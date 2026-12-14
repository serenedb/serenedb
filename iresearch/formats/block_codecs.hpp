//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/block_codecs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/mutex.hpp"
#include <initializer_list>
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/unique_ptr.hpp"

#include <climits>
#include <span>

struct z_stream_s;
struct ZSTD_DCtx_s;
struct ZSTD_CCtx_s;
struct LZ4F_dctx_s;
struct LZ4F_cctx_s;
struct BrotliDecoderStateStruct;
struct BrotliEncoderStateStruct;

namespace duckdb {

namespace message {
class Writer;
} // namespace message

class BlockStreamDecoder;

enum class BlockCodec : uint8_t { DEFLATE, GZIP, SNAPPY, ZSTD, LZ4, LZ4_FRAME, BROTLI, LZ4_HADOOP, ZLIB };

optional<BlockCodec> ParseBlockCodecOption(const string &value, std::initializer_list<BlockCodec> allowed,
                                           std::string_view format);
int ParseBlockLevelOption(optional<BlockCodec> codec, optional<int64_t> level);

constexpr idx_t SnappyMaxUncompressedLength(idx_t compressed_size) {
	constexpr idx_t SNAPPY_COPY_BYTES = 3;
	constexpr idx_t SNAPPY_MAX_COPY = 64;
	return (compressed_size / SNAPPY_COPY_BYTES + 1) * SNAPPY_MAX_COPY;
}

data_ptr_t GrowAllocatedData(irs::TrackedAllocator<> allocator, AllocatedData &data, idx_t used, idx_t size,
                             idx_t padding = 0);

struct ZstdFrame {
	idx_t compressed = 0;
	idx_t content = 0;
};

bool TryGetZstdFrame(const_data_ptr_t data, idx_t size, ZstdFrame &frame);
idx_t ZstdStreamInSize();
idx_t ZstdStreamOutSize();

class BlockDecompressor {
public:
	bool TryDecompress(BlockCodec codec, const_data_ptr_t src, idx_t src_size, data_ptr_t dst, idx_t dst_size,
	                   string &error);
	bool TryDecompress(BlockCodec codec, const_data_ptr_t src, idx_t src_size, irs::TrackedAllocator<> allocator, idx_t padding,
	                   AllocatedData &out, idx_t &size, string &error);

private:
	class Output;

	bool Decompress(BlockCodec codec, const_data_ptr_t src, idx_t src_size, Output &out, string &error);
	bool Stream(BlockCodec codec, const_data_ptr_t src, idx_t src_size, Output &out, string &error);
	bool Snappy(const_data_ptr_t src, idx_t src_size, Output &out, string &error);
	bool Zstd(const_data_ptr_t src, idx_t src_size, Output &out, string &error);
	bool Lz4(const_data_ptr_t src, idx_t src_size, Output &out, string &error);
	bool Lz4Hadoop(const_data_ptr_t src, idx_t src_size, Output &out, string &error);
};

class BlockCompressor {
public:
	static constexpr int DEFAULT_LEVEL = INT_MIN;

	static bool TakesLevel(BlockCodec codec);
	static int CheckLevel(BlockCodec codec, optional<int64_t> level);

	explicit BlockCompressor(BlockCodec codec, int level = DEFAULT_LEVEL);
	~BlockCompressor();
	BlockCompressor(const BlockCompressor &) = delete;
	BlockCompressor &operator=(const BlockCompressor &) = delete;

	idx_t MaxCompressedSize(idx_t size);
	idx_t Compress(const_data_ptr_t src, idx_t size, data_ptr_t dst, idx_t capacity);
	idx_t Compress(std::span<const std::span<const data_t>> inputs, bool finish, data_ptr_t dst, idx_t capacity);
	idx_t CompressOrStore(const_data_ptr_t src, idx_t size, data_ptr_t dst, idx_t capacity);

private:
	z_stream_s &Zlib();
	void Deflate(std::span<const data_t> input, int flush, data_ptr_t dst, idx_t capacity, idx_t &written);
	idx_t TryCompressOne(std::span<const data_t> input, data_ptr_t dst, idx_t capacity);
	idx_t Lz4Block(std::span<const data_t> input, data_ptr_t dst, idx_t capacity);

	friend class BlockStreamEncoder;

private:
	const BlockCodec codec;
	const int level;
	unique_ptr<z_stream_s> zlib;
	ZSTD_CCtx_s *zstd = nullptr;
	LZ4F_cctx_s *lz4f = nullptr;
	unsafe_unique_array<data_t> lz4_state;
};

template <class T>
class BlockCodecPool {
public:
	class Lease {
	public:
		Lease(BlockCodecPool &pool_p, unique_ptr<T> item_p) : pool(pool_p), item(std::move(item_p)) {
		}
		~Lease() {
			pool.Return(std::move(item));
		}
		Lease(const Lease &) = delete;
		Lease &operator=(const Lease &) = delete;

		T &operator*() {
			return *item;
		}
		T *operator->() {
			return item.get();
		}

	private:
		BlockCodecPool &pool;
		unique_ptr<T> item;
	};

	template <class... ARGS>
	Lease Take(ARGS &&... args) {
		return TakeOr([&]() { return make_uniq<T>(std::forward<ARGS>(args)...); });
	}

	template <class CREATE>
	Lease TakeOr(CREATE &&create) {
		{
			lock_guard<mutex> guard(lock);
			if (!idle.empty()) {
				auto item = std::move(idle.back());
				idle.pop_back();
				return Lease(*this, std::move(item));
			}
		}
		return Lease(*this, create());
	}

private:
	void Return(unique_ptr<T> item) {
		if (!item) {
			return;
		}
		lock_guard<mutex> guard(lock);
		idle.push_back(std::move(item));
	}

	mutex lock;
	vector<unique_ptr<T>> idle;
};

using BlockDecompressorPool = BlockCodecPool<BlockDecompressor>;

class BlockCompressorPool : public BlockCodecPool<BlockCompressor> {
public:
	BlockCompressorPool(BlockCodec codec_p, int level_p) : codec(codec_p), level(level_p) {
	}

	BlockCodec Codec() const {
		return codec;
	}
	int Level() const {
		return level;
	}
	Lease Take() {
		return BlockCodecPool::Take(codec, level);
	}

private:
	const BlockCodec codec;
	const int level;
};

class BlockStreamDecoder {
public:
	explicit BlockStreamDecoder(BlockCodec codec);
	~BlockStreamDecoder();
	BlockStreamDecoder(const BlockStreamDecoder &) = delete;
	BlockStreamDecoder &operator=(const BlockStreamDecoder &) = delete;

	void Reset();
	void IgnoreChecksums();
	void LimitWindow(int window_log);
	bool Decode(const_data_ptr_t &in, idx_t &in_size, data_ptr_t &out, idx_t &out_size, string &error);
	bool Started() const {
		return started;
	}
	bool InStream() const {
		return in_stream;
	}
	bool Ended() const {
		return ended;
	}

private:
	bool Inflate(const_data_ptr_t &in, idx_t &in_size, data_ptr_t &out, idx_t &out_size, string &error);
	bool Zstd(const_data_ptr_t &in, idx_t &in_size, data_ptr_t &out, idx_t &out_size, string &error);
	bool Lz4Frame(const_data_ptr_t &in, idx_t &in_size, data_ptr_t &out, idx_t &out_size, string &error);
	bool Brotli(const_data_ptr_t &in, idx_t &in_size, data_ptr_t &out, idx_t &out_size, string &error);

private:
	const BlockCodec codec;
	unique_ptr<z_stream_s> zlib;
	ZSTD_DCtx_s *zstd = nullptr;
	LZ4F_dctx_s *lz4f = nullptr;
	BrotliDecoderStateStruct *brotli = nullptr;
	bool validate = true;
	bool started = false;
	bool in_stream = false;
	bool ended = false;
};

class BlockStreamEncoder {
public:
	BlockStreamEncoder(BlockCodec codec, int level);
	~BlockStreamEncoder();
	BlockStreamEncoder(const BlockStreamEncoder &) = delete;
	BlockStreamEncoder &operator=(const BlockStreamEncoder &) = delete;

	void Encode(std::span<const data_t> input, bool finish, message::Writer &out);
	void EncodeAll(std::span<const data_t> input, message::Writer &out);

private:
	void Deflate(std::span<const data_t> input, bool finish, message::Writer &out);
	void ZstdStream(std::span<const data_t> input, bool finish, message::Writer &out);
	void BrotliStream(std::span<const data_t> input, bool finish, message::Writer &out);
	void Lz4Stream(std::span<const data_t> input, bool finish, message::Writer &out);
	void Lz4Update(std::span<const data_t> slice, bool stable, message::Writer &out);

private:
	const BlockCodec codec;
	const int level;
	BlockCompressor compressor;
	BrotliEncoderStateStruct *brotli = nullptr;
	idx_t lz4_out_size = 0;
	unsafe_unique_array<data_t> lz4_pending;
	idx_t lz4_pending_half = 0;
	idx_t lz4_pending_size = 0;
	bool lz4_started = false;
	vector<data_t> snappy_pending;
};

} // namespace duckdb
