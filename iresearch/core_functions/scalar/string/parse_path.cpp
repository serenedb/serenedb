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

#include <optional>
#include <string_view>

#include "iresearch/common/local_file_system.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"

namespace duckdb {
namespace {

std::string_view GetSeparator(std::string_view option) {
  if (option == "system") {
    static const auto kSystemSeparator =
      FileSystem::CreateLocal()->PathSeparator("");
    return kSystemSeparator;
  }
  if (option == "forward_slash") {
    return "/";
  }
  if (option == "backslash") {
    return "\\";
  }
  return "/\\";
}

class PathOptions {
 public:
  explicit PathOptions(const DataChunk& args) {
    for (idx_t i = 1; i < args.ColumnCount(); i++) {
      if (args.data[i].GetType().id() == LogicalTypeId::BOOLEAN) {
        _trim_extensions.emplace(args.data[i]);
      } else {
        _separators.emplace(args.data[i]);
      }
    }
  }

  std::string_view Separator(idx_t row) const {
    if (_separators) {
      if (const auto separator = (*_separators)[row]; separator.IsValid()) {
        return GetSeparator(separator.GetValue().AsView());
      }
    }
    return GetSeparator({});
  }

  bool TrimExtension(idx_t row) const {
    if (!_trim_extensions) {
      return false;
    }
    const auto trim_extension = (*_trim_extensions)[row];
    return trim_extension.IsValid() && trim_extension.GetValue();
  }

 private:
  std::optional<VectorIterator<string_t>> _separators;
  std::optional<VectorIterator<bool>> _trim_extensions;
};

std::string_view Dirname(std::string_view path, const PathOptions& options,
                         idx_t row) {
  const auto separator = path.find_first_of(options.Separator(row));
  if (separator == std::string_view::npos) {
    return {};
  }
  return path.substr(0, separator ? separator : 1);
}

std::string_view Dirpath(std::string_view path, const PathOptions& options,
                         idx_t row) {
  const auto separator = path.find_last_of(options.Separator(row));
  if (separator == std::string_view::npos) {
    return {};
  }
  return path.size() == 1 ? path : path.substr(0, separator);
}

std::string_view Filename(std::string_view path, const PathOptions& options,
                          idx_t row) {
  if (const auto separator = path.find_last_of(options.Separator(row));
      separator != std::string_view::npos) {
    path.remove_prefix(separator + 1);
  }
  return options.TrimExtension(row) ? path.substr(0, path.find_last_of('.'))
                                    : path;
}

using PathPart = std::string_view (*)(std::string_view path,
                                      const PathOptions& options, idx_t row);

template<PathPart Part>
void PathPartFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  const PathOptions options{args};
  const auto paths = args.data[0].Values<string_t>();
  result.SetVectorType(VectorType::FLAT_VECTOR);
  StringVector::AddHeapReference(result, args.data[0]);
  auto writer = FlatVector::Writer<string_t>(result, args.size());
  for (idx_t row = 0; row < args.size(); row++) {
    const auto path = paths[row];
    if (path.IsValid()) {
      writer.WriteStringRef(
        string_t{Part(path.GetValue().AsView(), options, row)});
    } else {
      writer.WriteNull();
    }
  }
}

template<typename Emit>
void SplitPath(std::string_view path, std::string_view separators,
               Emit&& emit) {
  for (bool first = true; !path.empty(); first = false) {
    const auto separator = path.find_first_of(separators);
    if (separator == std::string_view::npos) {
      emit(path);
      return;
    }
    if (separator || first) {
      emit(path.substr(0, separator ? separator : 1));
    }
    path.remove_prefix(separator + 1);
  }
}

void ParsePathFunction(DataChunk& args, ExpressionState& state,
                       Vector& result) {
  const PathOptions options{args};
  const auto paths = args.data[0].Values<string_t>();
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto writer =
    FlatVector::Writer<VectorListType<string_t>>(result, args.size());
  for (idx_t row = 0; row < args.size(); row++) {
    const auto path = paths[row];
    if (!path.IsValid()) {
      writer.WriteNull();
      continue;
    }
    auto parts = writer.WriteDynamicList();
    SplitPath(path.GetValue().AsView(), options.Separator(row),
              [&](std::string_view part) {
                parts.WriteElement().WriteValue(string_t{part});
              });
  }
}

ScalarFunction PathPartOverload(scalar_function_t function) {
  return ScalarFunction({}, LogicalType::VARCHAR, std::move(function), nullptr,
                        nullptr, nullptr, LogicalType::INVALID,
                        FunctionStability::CONSISTENT,
                        FunctionNullHandling::SPECIAL_HANDLING);
}

}  // namespace

ScalarFunctionSet ParseDirnameFun::GetFunctions() {
  ScalarFunctionSet parse_dirname;
  auto func = PathPartOverload(PathPartFunction<Dirname>);
  func.GetSignature().AddParameter("path", LogicalType::VARCHAR);
  parse_dirname.AddFunction(func);
  func.GetSignature().AddParameter("separator", LogicalType::VARCHAR);
  parse_dirname.AddFunction(func);
  return parse_dirname;
}

ScalarFunctionSet ParseDirpathFun::GetFunctions() {
  ScalarFunctionSet parse_dirpath;
  auto func = PathPartOverload(PathPartFunction<Dirpath>);
  func.GetSignature().AddParameter("path", LogicalType::VARCHAR);
  parse_dirpath.AddFunction(func);
  func.GetSignature().AddParameter("separator", LogicalType::VARCHAR);
  parse_dirpath.AddFunction(func);
  return parse_dirpath;
}

ScalarFunctionSet ParseFilenameFun::GetFunctions() {
  ScalarFunctionSet parse_filename;
  auto base = PathPartOverload(PathPartFunction<Filename>);
  base.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  parse_filename.AddFunction(base);

  auto with_separator = base;
  with_separator.GetSignature().AddParameter("separator", LogicalType::VARCHAR);
  parse_filename.AddFunction(with_separator);

  auto with_trim = base;
  with_trim.GetSignature().AddParameter("trim_extension", LogicalType::BOOLEAN);
  parse_filename.AddFunction(with_trim);

  with_trim.GetSignature().AddParameter("separator", LogicalType::VARCHAR);
  parse_filename.AddFunction(with_trim);
  return parse_filename;
}

ScalarFunctionSet ParsePathFun::GetFunctions() {
  ScalarFunctionSet parse_path;
  ScalarFunction func({}, LogicalType::LIST(LogicalType::VARCHAR),
                      ParsePathFunction, nullptr, nullptr, nullptr,
                      LogicalType::INVALID, FunctionStability::CONSISTENT,
                      FunctionNullHandling::SPECIAL_HANDLING);
  func.GetSignature().AddParameter("path", LogicalType::VARCHAR);
  parse_path.AddFunction(func);
  func.GetSignature().AddParameter("separator", LogicalType::VARCHAR);
  parse_path.AddFunction(func);
  return parse_path;
}

}  // namespace duckdb
