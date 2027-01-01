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

#include <string>

namespace duckdb {

struct ExplainParts {
  bool operator==(const ExplainParts&) const = default;

  bool costs = true;
  bool timing = true;
  bool summary = true;
};

//! ProfilerPrintFormat identifies an EXPLAIN / profiler output format by name
//! (e.g. "json", "text").
struct ProfilerPrintFormat {
  ProfilerPrintFormat() : format("default") {}
  explicit ProfilerPrintFormat(std::string format)
    : format(std::move(format)) {}

  //! Named formats.
  static ProfilerPrintFormat Default() {
    return ProfilerPrintFormat("default");
  }
  static ProfilerPrintFormat Text() { return ProfilerPrintFormat("text"); }
  static ProfilerPrintFormat JSON() { return ProfilerPrintFormat("json"); }
  static ProfilerPrintFormat HTML() { return ProfilerPrintFormat("html"); }
  static ProfilerPrintFormat Graphviz() {
    return ProfilerPrintFormat("graphviz");
  }
  static ProfilerPrintFormat YAML() { return ProfilerPrintFormat("yaml"); }
  static ProfilerPrintFormat Mermaid() {
    return ProfilerPrintFormat("mermaid");
  }

  bool operator==(const ProfilerPrintFormat& other) const = default;
  bool IsDefault() const { return format == "default"; }

  //! The canonical (lowercase) format name.
  const std::string& ToString() const { return format; }

  std::string format;
  ExplainParts parts;
};

}  // namespace duckdb
