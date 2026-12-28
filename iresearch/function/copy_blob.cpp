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

#include "iresearch/common/file_system.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/formats/copy_options.hpp"
#include "iresearch/formats/copy_rows_writer.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/main/client_context.hpp"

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
    throw BinderException(
      "\"COPY (FORMAT BLOB)\" only supports a single BLOB column");
  }

  auto result = std::make_unique<WriteBlobBindData>();

  for (const auto* option : CopyOptionsByName(input.info.options)) {
    const auto& option_name = option->first;
    if (option_name != "compression" && option_name != "compression_level") {
      throw BinderException("Unrecognized option for COPY (FORMAT BLOB): %s",
                            SQLIdentifier::ToString(option_name));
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
