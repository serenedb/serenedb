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

#pragma once

#include <memory>
#include <string>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/execution/explain/render_tree.hpp"
#include "server/execution/explain/tree_renderer/base.hpp"
#include "server/session/profiler/print_format.hpp"

namespace duckdb {

class ClientContext;
class QueryProfiler;
class ProfilingNode;

//! TreeRenderer renders a plan/operator tree (for EXPLAIN) or a query
//! profiler's output in a particular format. It is the single renderer
//! abstraction: each format (text, JSON, HTML, GraphViz, Mermaid, YAML) is one
//! subclass that handles both EXPLAIN rendering and profiler output. New
//! formats are added in CreateRenderer.
class TreeRenderer {
 public:
  explicit TreeRenderer() {}
  virtual ~TreeRenderer() = default;

 public:
  //! Render the tree into a BaseTreeRenderer (e.g. a StringTreeRenderer, or a
  //! highlighting-aware sink)
  void ToStream(RenderTree& root, BaseTreeRenderer& ss);
  virtual void ToStreamInternal(RenderTree& root, BaseTreeRenderer& ss) = 0;

  //! Called once after this renderer has produced its output (end of ToStream,
  //! and after RenderProfiler). Lets a renderer perform a one-shot side effect
  //! for the render (e.g. open the rendered result in a browser).
  virtual void Finish() {}

  //! Whether this format produces a single standalone artifact (e.g. one HTML
  //! page opened in a browser). For such formats EXPLAIN renders only the final
  //! plan instead of every stage, so a single artifact is produced.
  virtual bool RendersSinglePlan() { return false; }
  virtual bool RendersLines() { return false; }

  //! Returns the sink to render into when printing this format's output
  //! directly. Only invoked when we are about to print (the default renderer
  //! writes straight to the output stream), so it is never created for the
  //! string-producing paths. Formats can override this to provide a
  //! highlighting-aware sink.
  virtual std::unique_ptr<BaseTreeRenderer> GetPrintRenderer() {
    return std::make_unique<PrinterTreeRenderer>();
  }
  //! Create a renderer for the given format, consulting the pluggable registry
  //! and configuring built-ins from the client's "profiling_renderer_settings".
  //! Matched case-insensitively; throws if unknown, nullptr for "no_output".
  static std::unique_ptr<TreeRenderer> CreateRenderer(ClientContext& context,
                                                      const std::string& name);
  static std::unique_ptr<TreeRenderer> CreateRenderer(
    ClientContext& context, const ProfilerPrintFormat& format);

  //! Create a built-in renderer without configuring it or consulting the
  //! registry (no ClientContext available)
  static std::unique_ptr<TreeRenderer> CreateRenderer(const std::string& name);
  static std::unique_ptr<TreeRenderer> CreateRenderer(
    const ProfilerPrintFormat& format);

  template<typename T>
  static std::string RenderPlan(const T& op,
                                optional_ptr<ClientContext> context,
                                const ProfilerPrintFormat& format) {
    auto renderer =
      context ? CreateRenderer(*context, format) : CreateRenderer(format);
    if (!renderer) {
      // formats without output (e.g. "no_output") render nothing
      return std::string();
    }
    StringTreeRenderer ss;
    auto tree = RenderTree::CreateRenderTree(op);
    renderer->ToStream(*tree, ss);
    return ss.str();
  }

  //! Generic configuration of the renderer: passes renderer settings (e.g. from
  //! the "profiling_renderer_settings" setting) to the renderer. Renderers
  //! override this to handle the settings they support, and throw on invalid
  //! setting values. Unrecognized settings are ignored - they may be intended
  //! for a different renderer.
  virtual void Configure(
    const irs::containers::FlatHashMap<std::string, Value>& settings) {}

  virtual bool UsesRawKeyNames() { return false; }
  virtual void Render(const ProfilingNode& op, BaseTreeRenderer& ss) {}

  //! Render the profiler's output into the given sink. Only called when
  //! profiling is enabled. The base implementation renders the profiling node
  //! tree; formats with richer output (text, JSON) override this.
  virtual void RenderProfiler(const QueryProfiler& profiler,
                              BaseTreeRenderer& ss);
  //! The message shown (in this format) when profiling is disabled.
  virtual std::string RenderProfilerDisabled();

  ExplainParts parts;
};

}  // namespace duckdb
