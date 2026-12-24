////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/function/file_readers.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/strip.h>

#include <utility>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/kind.h"
#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"

namespace duckdb {
namespace {

struct FileReader {
  std::string_view function;
  std::span<const std::string_view> extensions;
};

constexpr std::string_view kCsv[] = {"csv", "tsv"};
constexpr std::string_view kParquet[] = {"parquet"};
constexpr std::string_view kJson[] = {"json", "jsonl", "ndjson", "geojson",
                                      "geojsonl"};
constexpr std::string_view kAvro[] = {"avro"};
constexpr std::string_view kShapefile[] = {"shp"};
constexpr std::string_view kOsm[] = {"osm.pbf"};
constexpr std::string_view kArrow[] = {"arrows", "arrow"};

constexpr FileReader kReaders[] = {
  {"read_csv_auto", kCsv},     {"parquet_scan", kParquet},
  {"read_json_auto", kJson},   {"read_avro", kAvro},
  {"st_readshp", kShapefile},  {"st_readosm", kOsm},
  {"read_markdown", kMarkdownExtensions}, {"read_arrow", kArrow},
};

bool EndsWithExtension(std::string_view name,
                       std::span<const std::string_view> extensions) {
  if (!absl::ConsumeSuffix(
        &name, CompressionExtensionFromType(FileCompressionType::GZIP))) {
    absl::ConsumeSuffix(
      &name, CompressionExtensionFromType(FileCompressionType::ZSTD));
  }
  return absl::c_any_of(extensions, [&](std::string_view extension) {
    auto rest = name;
    return absl::ConsumeSuffix(&rest, extension) && rest.ends_with('.');
  });
}

}  // namespace

bool HasExtension(std::string_view path,
                  std::span<const std::string_view> extensions) {
  const auto lower = absl::AsciiStrToLower(path);
  const std::string_view name{lower};
  if (EndsWithExtension(name, extensions)) {
    return true;
  }
  for (auto query = name.find_first_of("?#"); query != std::string_view::npos;
       query = name.find_first_of("?#", query + 1)) {
    if (EndsWithExtension(name.substr(0, query), extensions)) {
      return true;
    }
  }
  const auto file = name.substr(0, name.find_first_of("?#"));
  const auto revision = file.rfind('@');
  return revision != std::string_view::npos &&
         file.find_first_of("/\\", revision) == std::string_view::npos &&
         EndsWithExtension(file.substr(0, revision), extensions);
}

std::unique_ptr<TableFunctionRef> ReaderOf(ClientContext& context,
                                           const std::string& path) {
  const auto* reader = absl::c_find_if(kReaders, [&](const FileReader& each) {
    return HasExtension(path, each.extensions);
  });
  if (reader == std::end(kReaders) ||
      !sdb::catalog::Builtins::Get().Find(sdb::catalog::Kind::TableFunction,
                                          reader->function)) {
    return nullptr;
  }
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(ConstantExpression::String(path));
  auto call = std::make_unique<TableFunctionRef>();
  call->function = FunctionExpression::Builtin(
    reader->function, std::move(arguments), sdb::catalog::Kind::TableFunction);
  if (!FileSystem::HasGlob(path)) {
    call->alias = FileSystem::GetFileSystem(context).ExtractBaseName(path);
  }
  return call;
}

}  // namespace duckdb
