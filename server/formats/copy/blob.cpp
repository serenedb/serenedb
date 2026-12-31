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

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/entries_by_key.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/copy/rows_writer.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/copy_function.hpp"

namespace duckdb {

//----------------------------------------------------------------------------------------------------------------------
// Bind
//----------------------------------------------------------------------------------------------------------------------
namespace {

class BlobCopyEncoder final : public CopyRowsEncoder {
 public:
  void Encode(DataChunk& chunk, message::Buffer& out) final {
    D_ASSERT(chunk.ColumnCount() == 1);
    message::Writer writer(out);
    for (auto entry : chunk.data[0].Values<string_t>()) {
      if (entry.IsValid()) {
        auto& blob = entry.GetValue();
        writer.Write(std::string_view(blob.GetData(), blob.GetSize()));
      }
    }
    writer.Commit(false);
  }
};

struct WriteBlobBindData final : public CopyRowsBindData {
  FileCompressionType compression_type = FileCompressionType::AUTO_DETECT;
  std::optional<int64_t> compression_level;

  std::unique_ptr<CopyRowsEncoder> MakeEncoder(ClientContext&) const final {
    return std::make_unique<BlobCopyEncoder>();
  }
  FileCompressionType Compression() const final { return compression_type; }
  std::optional<int64_t> CompressionLevel() const final {
    return compression_level;
  }
};

std::unique_ptr<FunctionData> WriteBlobBind(
  ClientContext& context, CopyFunctionBindInput& input,
  const std::vector<Identifier>& names,
  const std::vector<LogicalType>& sql_types) {
  if (sql_types.size() != 1 || sql_types.back().id() != LogicalTypeId::BLOB) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("\"COPY (FORMAT BLOB)\" only supports a single BLOB column"));
  }

  auto result = std::make_unique<WriteBlobBindData>();

  for (const auto* option : irs::containers::EntriesByKey(input.info.options)) {
    const auto& option_name = option->first;
    if (option_name != "compression" && option_name != "compression_level") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Unrecognized option for COPY (FORMAT BLOB): ",
                              SQLIdentifier::ToString(option_name)));
    }
  }
  auto compression = ParseCompressionOptions(input.info.options);
  result->compression_type = std::move(compression.file);
  result->compression_level = compression.level;
  AppendCompressionExtension(input.file_extension, result->compression_type);

  return std::move(result);
}

}  // namespace

//----------------------------------------------------------------------------------------------------------------------
// Register
//----------------------------------------------------------------------------------------------------------------------
void RegisterCopyFunctions(BuiltinFunctions& builtins) {
  CopyFunction info("blob");
  info.copy_to_bind = WriteBlobBind;
  SetCopyRowsCallbacks(info);
  info.extension = "blob";

  builtins.AddFunction(std::move(info));
}

}  // namespace duckdb
