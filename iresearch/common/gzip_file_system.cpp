#include "iresearch/common/gzip_file_system.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/formats/block_codecs.hpp"

#define ZLIB_CONST
#include <zlib.h>

#include "iresearch/common/limits.hpp"
#include "iresearch/main/client_context.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

namespace {

class GZipPiecedFile : public PiecedFile {
public:
	explicit GZipPiecedFile(int level) : level(level) {
	}

	unique_ptr<PieceCompressor> CreateCompressor() const override {
		return CreateCodecPieceCompressor(BlockCodec::DEFLATE, level, false, true);
	}
	string Head() const override {
		const unsigned char header[GZIP_HEADER_MINSIZE] = {0x1F, 0x8B, GZIP_COMPRESSION_DEFLATE, 0, 0, 0, 0, 0,
		                                                   0,    0xFF};
		return string(const_char_ptr_cast(header), GZIP_HEADER_MINSIZE);
	}
	void Append(const CompressedPiece &piece) override {
		crc = crc32_combine(crc, piece.input_crc, UnsafeNumericCast<z_off64_t>(piece.input_size));
		size += piece.input_size;
		ended = piece.last;
	}
	string Tail() const override {
		unsigned char footer[GZIP_FOOTER_SIZE];
		for (idx_t i = 0; i < sizeof(uint32_t); i++) {
			footer[i] = static_cast<unsigned char>(crc >> (8 * i));
			footer[sizeof(uint32_t) + i] = static_cast<unsigned char>(size >> (8 * i));
		}
		return absl::StrCat(
		    ended ? std::string_view() : std::string_view(const_char_ptr_cast(FINAL_BLOCK), sizeof(FINAL_BLOCK)),
		    std::string_view(const_char_ptr_cast(footer), GZIP_FOOTER_SIZE));
	}

private:
	static constexpr unsigned char FINAL_BLOCK[] = {0x03, 0x00};

	const int level;
	uLong crc = 0;
	idx_t size = 0;
	bool ended = false;
};

struct GZipFileSystemHolder {
	GZipFileSystem gzip_fs;
};

class GZipFile : private GZipFileSystemHolder, public CompressedFile {
public:
	GZipFile(QueryContext context, unique_ptr<FileHandle> child_handle_p, const string &path, bool write)
	    : CompressedFile(gzip_fs, std::move(child_handle_p), path) {
		Initialize(context, write);
	}
	FileCompressionType GetFileCompressionType() override {
		return FileCompressionType::GZIP;
	}
};

} // namespace

string GZipFileSystem::UncompressGZIPString(const string &in) {
	return UncompressGZIPString(in.data(), in.size());
}

string GZipFileSystem::UncompressGZIPString(const char *data, idx_t size) {
	BlockDecompressor decompressor;
	AllocatedData decompressed;
	idx_t decompressed_size;
	string error;
	if (!decompressor.TryDecompress(BlockCodec::GZIP, const_data_ptr_cast(data), size, Allocator::DefaultAllocator(), 0,
	                                decompressed, decompressed_size, error)) {
		throw IOException("Failed to uncompress a GZIP stream: %s", error);
	}
	return string(const_char_ptr_cast(decompressed.get()), decompressed_size);
}

unique_ptr<FileHandle> GZipFileSystem::OpenCompressedFile(QueryContext context, unique_ptr<FileHandle> handle,
                                                          bool write) {
	try {
		auto path = handle->path;
		return make_uniq<GZipFile>(context, std::move(handle), path, write);
	} catch (...) {
		auto error = std::current_exception();
		if (handle) {
			try {
				handle->AbortWrite();
			} catch (...) { // NOLINT
			}
		}
		std::rethrow_exception(error);
	}
}

unique_ptr<StreamWrapper> GZipFileSystem::CreateStream() {
	return CreateCodecStream(BlockCodec::GZIP, "GZIP", true);
}

unique_ptr<PiecedFile> GZipFileSystem::CreatePieces(optional<int64_t> level) {
	return make_uniq<GZipPiecedFile>(BlockCompressor::CheckLevel(BlockCodec::GZIP, level));
}

idx_t GZipFileSystem::InBufferSize() {
	return BUFFER_SIZE;
}

idx_t GZipFileSystem::OutBufferSize() {
	return BUFFER_SIZE;
}

} // namespace duckdb
