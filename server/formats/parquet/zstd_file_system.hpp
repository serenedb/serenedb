//===----------------------------------------------------------------------===//
//                         DuckDB
//
// zstd_file_system.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <stdint.h>
#include <string>

#include "server/database/engine.hpp"
#include "server/database/files/compressed_file_system.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/typedefs.hpp"
#include <memory>

namespace duckdb {

class ZStdFileSystem : public CompressedFileSystem {
public:
	std::unique_ptr<FileHandle> OpenCompressedFile(QueryContext context, std::unique_ptr<FileHandle> handle, bool write) override;

	std::string GetName() const override {
		return "ZStdFileSystem";
	}

	FileCompressionType GetCompressionType() override {
		return FileCompressionType::ZSTD;
	}

	bool CanHandleFile(const std::string &fpath) override {
		return IsFileCompressed(fpath, FileCompressionType::ZSTD);
	}

	std::unique_ptr<StreamWrapper> CreateStream() override;
	idx_t InBufferSize() override;
	idx_t OutBufferSize() override;
	std::unique_ptr<PiecedFile> CreatePieces(std::optional<int64_t> level) override;
	bool FindPieces(const_data_ptr_t data, idx_t size, std::vector<PieceSpan> &pieces) override;
	std::unique_ptr<PieceDecompressor> CreateDecompressor() override;

	static int64_t DefaultCompressionLevel();
	static int64_t MaximumCompressionLevel();
};

} // namespace duckdb
