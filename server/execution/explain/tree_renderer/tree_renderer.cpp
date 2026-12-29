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

#include "server/execution/explain/tree_renderer/tree_renderer.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_join.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/execution/explain/tree_renderer/compact.hpp"
#include "server/execution/explain/tree_renderer/graphviz.hpp"
#include "server/execution/explain/tree_renderer/html.hpp"
#include "server/execution/explain/tree_renderer/json.hpp"
#include "server/execution/explain/tree_renderer/mermaid.hpp"
#include "server/execution/explain/tree_renderer/text.hpp"
#include "server/execution/explain/tree_renderer/yaml.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/session/profiler/print_format.hpp"
#include "server/session/profiler/query_profiler.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Profiler output (base implementations)
//===--------------------------------------------------------------------===//
void TreeRenderer::RenderProfiler(const QueryProfiler& profiler,
                                  BaseTreeRenderer& ss) {
  // by default, render the profiling node tree using this renderer (covers
  // HTML/GraphViz/Mermaid)
  profiler.RenderProfilingNodeTree(*this, ss);
}

std::unique_ptr<BaseTreeRenderer> TreeRenderer::GetPrintRenderer() {
  return std::make_unique<PrinterTreeRenderer>();
}

std::string TreeRenderer::RenderProfilerDisabled() {
  return "Query profiling is disabled. Use 'PRAGMA enable_profiling;' to "
         "enable profiling!";
}

//===--------------------------------------------------------------------===//
// Built-in print format registry
//===--------------------------------------------------------------------===//
template<typename T>
static std::unique_ptr<TreeRenderer> MakeRenderer() {
  return std::make_unique<T>();
}

static std::unique_ptr<TreeRenderer> MakeNoOutputRenderer() {
  // the "no_output" format renders nothing and so has no renderer
  return nullptr;
}

struct ProfilerPrintFormatEntry {
  const char* name;
  std::unique_ptr<TreeRenderer> (*create_renderer)();
};

static const ProfilerPrintFormatEntry PRINT_FORMATS[] = {
  {"default", MakeRenderer<TextTreeRenderer>},
  {"text", MakeRenderer<TextTreeRenderer>},
  {"query_tree", MakeRenderer<TextTreeRenderer>},
  {"query_tree_optimizer", MakeRenderer<TextTreeRenderer>},
  // format that renders no output at all
  {"no_output", MakeNoOutputRenderer},
  {"json", MakeRenderer<JSONTreeRenderer>},
  {"html", MakeRenderer<HTMLTreeRenderer>},
  {"graphviz", MakeRenderer<GRAPHVIZTreeRenderer>},
  {"yaml", MakeRenderer<YAMLTreeRenderer>},
  {"mermaid", MakeRenderer<MermaidTreeRenderer>},
  {"compact", MakeRenderer<CompactTreeRenderer>},
};

//! Look up the registry entry for a format name, throwing an error that lists
//! the valid names when unknown.
static const ProfilerPrintFormatEntry& LookupProfilerPrintFormat(
  const std::string& name) {
  for (auto& entry : PRINT_FORMATS) {
    if (absl::EqualsIgnoreCase(name, entry.name)) {
      return entry;
    }
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("\"", name,
            "\" is not a valid FORMAT argument, valid options are: ",
            absl::StrJoin(
              PRINT_FORMATS, ", ",
              [](std::string* out, const ProfilerPrintFormatEntry& entry) {
                out->append(entry.name);
              })));
}

std::unique_ptr<TreeRenderer> TreeRenderer::CreateRenderer(
  const std::string& name) {
  return LookupProfilerPrintFormat(name).create_renderer();
}

std::unique_ptr<TreeRenderer> TreeRenderer::CreateRenderer(
  const ProfilerPrintFormat& format) {
  return CreateRenderer(format.ToString());
}

std::unique_ptr<TreeRenderer> TreeRenderer::CreateRenderer(
  ClientContext& context, const std::string& name) {
  if (auto renderer = CreateShellRenderer(context, name)) {
    return renderer;
  }
  auto renderer = CreateRenderer(name);
  if (renderer) {
    renderer->Configure(context.config.profiling_renderer_settings);
  }
  return renderer;
}

std::unique_ptr<TreeRenderer> TreeRenderer::CreateRenderer(
  ClientContext& context, const ProfilerPrintFormat& format) {
  return CreateRenderer(context, format.ToString());
}

}  // namespace duckdb
