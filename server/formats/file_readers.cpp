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

#include "server/formats/file_readers.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/match.h>

#include <utility>
#include <vector>

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/kind.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"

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
constexpr std::string_view kFlatGeobuf[] = {"fgb"};
constexpr std::string_view kShapefile[] = {"shp"};
constexpr std::string_view kOsm[] = {"osm.pbf"};
constexpr std::string_view kArrow[] = {"arrows", "arrow"};

constexpr FileReader kReaders[] = {
  {"read_csv_auto", kCsv},
  {"parquet_scan", kParquet},
  {"read_json_auto", kJson},
  {"read_avro", kAvro},
  {"read_flatgeobuf", kFlatGeobuf},
  {"read_shapefile", kShapefile},
  {"read_osm", kOsm},
  {"read_markdown", kMarkdownExtensions},
  {"read_arrow", kArrow},
};

bool ConsumeSuffixIgnoreCase(std::string_view& name, std::string_view suffix) {
  if (!absl::EndsWithIgnoreCase(name, suffix)) {
    return false;
  }
  name.remove_suffix(suffix.size());
  return true;
}

struct PossibleNames {
  explicit PossibleNames(std::string_view path) {
    Add(path);
    auto query = path.find_first_of("?#");
    const auto file = path.substr(0, query);
    for (; query != std::string_view::npos;
         query = path.find_first_of("?#", query + 1)) {
      Add(path.substr(0, query));
    }
    const auto revision = file.rfind('@');
    if (revision != std::string_view::npos &&
        file.find_first_of("/\\", revision) == std::string_view::npos) {
      Add(file.substr(0, revision));
    }
  }

  void Add(std::string_view name) {
    if (!ConsumeSuffixIgnoreCase(
          name, CompressionExtensionFromType(FileCompressionType::GZIP))) {
      ConsumeSuffixIgnoreCase(
        name, CompressionExtensionFromType(FileCompressionType::ZSTD));
    }
    names.push_back(name);
  }
  bool Have(std::span<const std::string_view> extensions) const {
    return absl::c_any_of(names, [&](std::string_view name) {
      return absl::c_any_of(extensions, [&](std::string_view extension) {
        auto rest = name;
        return ConsumeSuffixIgnoreCase(rest, extension) && rest.ends_with('.');
      });
    });
  }

  absl::InlinedVector<std::string_view, 4> names;
};

}  // namespace

bool HasExtension(std::string_view path,
                  std::span<const std::string_view> extensions) {
  return PossibleNames{path}.Have(extensions);
}

std::unique_ptr<TableFunctionRef> ReaderOf(ClientContext& context,
                                           const std::string& path) {
  const PossibleNames names{path};
  const auto* reader = absl::c_find_if(kReaders, [&](const FileReader& each) {
    return names.Have(each.extensions);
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
