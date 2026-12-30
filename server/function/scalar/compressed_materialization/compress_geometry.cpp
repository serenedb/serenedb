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

#include <absl/base/internal/endian.h>

#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/compressed_materialization/functions.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"

namespace duckdb {
namespace {

// An internally stored non-empty POINT-XY geometry is always exactly these
// sizes: 1 byte little-endian byte order + 4 byte WKB type/meta (= 1) + 2
// doubles (X, Y)
constexpr auto POINT_XY_HEADER_SIZE = sizeof(uint8_t) + sizeof(uint32_t);
constexpr auto POINT_XY_COORD_SIZE = sizeof(double) + sizeof(double);
constexpr auto POINT_XY_BLOB_SIZE = POINT_XY_HEADER_SIZE + POINT_XY_COORD_SIZE;

uhugeint_t GeometryPointCompress(const string_t& input) {
  D_ASSERT(input.GetSize() == POINT_XY_BLOB_SIZE);

  // The 16 coordinate bytes (X, Y) follow the fixed 5-byte WKB header (byte
  // order + type)
  const auto coords =
    const_data_ptr_cast(input.GetData()) + POINT_XY_HEADER_SIZE;

  // Pack the coordinates into a UHUGEINT, reversing the byte order so that an
  // unsigned integer comparison of the result matches the lexicographic
  // (memcmp) byte comparison.
  return uhugeint_t(absl::big_endian::Load64(coords),
                    absl::big_endian::Load64(coords + sizeof(uint64_t)));
}

void GeometryPointCompressFunction(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  UnaryExecutor::Execute<string_t, uhugeint_t>(
    args.data[0], result,
    [](const string_t& input) { return GeometryPointCompress(input); },
    FunctionErrors::CANNOT_ERROR);
}

void GeometryPointDecompress(const uhugeint_t& input, const data_ptr_t output) {
  // Reconstruct the fixed POINT-XY WKB header: little-endian byte order (1) +
  // WKB type POINT (1)
  Store<uint8_t>(1, output);
  absl::little_endian::Store32(output + sizeof(uint8_t), 1);

  // Restore the coordinate bytes (inverse of the byte reversal in
  // GeometryPointCompress)
  const auto coords = output + POINT_XY_HEADER_SIZE;
  absl::big_endian::Store64(coords, input.upper);
  absl::big_endian::Store64(coords + sizeof(uint64_t), input.lower);
}

void GeometryPointDecompressFunction(DataChunk& args, ExpressionState& state,
                                     Vector& result) {
  UnaryExecutor::Execute<uhugeint_t, string_t>(
    args.data[0], result,
    [&](const uhugeint_t& input) {
      auto blob = StringVector::EmptyString(result, POINT_XY_BLOB_SIZE);
      GeometryPointDecompress(input, data_ptr_cast(blob.GetDataWriteable()));
      blob.Finalize();
      return blob;
    },
    FunctionErrors::CANNOT_ERROR);
}

}  // namespace

ScalarFunction CMGeometryPointCompressFun::GetFunction() {
  return CMUtils::Create("__internal_compress_geometry_point",
                         {LogicalType::GEOMETRY()}, LogicalType::UHUGEINT,
                         GeometryPointCompressFunction);
}

ScalarFunction CMGeometryPointDecompressFun::GetFunction() {
  return CMUtils::Create("__internal_decompress_geometry_point",
                         {LogicalType::UHUGEINT}, LogicalType::GEOMETRY(),
                         GeometryPointDecompressFunction);
}

ScalarFunction InternalCompressGeometryPointFun::GetFunction() {
  return CMGeometryPointCompressFun::GetFunction();
}

ScalarFunction InternalDecompressGeometryPointFun::GetFunction() {
  return CMGeometryPointDecompressFun::GetFunction();
}

}  // namespace duckdb
