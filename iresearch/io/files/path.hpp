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

#include <absl/strings/match.h>

#include <cstddef>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/string/util.hpp"

namespace duckdb {

//
// Parsed representation of a path string, covering posix, windows, URI, and UNC
// forms.
//
// FromString(raw) parses and normalizes the input; ToString() reconstructs it
// as scheme + authority + anchor + join(segments, sep) + tail
//
// Supported input forms and their parsed fields:
//
//   Input                         scheme        authority      anchor segments
//   IsAbsolute
//   ----------------------------  ------------  -----------    -------
//   ------------  ----------- "a/b"                         ""            "" ""
//   "a/b"         false
//   ""  (empty)                   ""            ""             ""       "."
//   false
//   "/"                           ""            ""             "/"      "" true
//   "/a/b"                        ""            ""             "/"      "a/b"
//   true
//   "/a/b/"                       ""            ""             "/"      "a/b"
//   true   (HasTrailingSeparator) "file:/a/b"                   "file:" "" "/"
//   "a/b"         true "file:///a/b"                 "file://"     "" "/" "a/b"
//   true "file://localhost/a/b"        "file://"     "localhost"    "/" "a/b"
//   true "s3://bucket/bar/baz"         "s3://"       "bucket"       "/"
//   "bar/baz"     true "C:\foo" (win)                ""            "" "C:\"
//   "foo"         true "C:relpath" (win)             ""            "" "C:"
//   "relpath"     false
//   "\\server\share\p" (win)      "\\"          "server\share" "\"      "p"
//   true
//   "\\?\UNC\server\share" (win)  "\\?\UNC\"    "server\share" "\"      "" true
//   "\\?\C:\foo" (win)            "\\?"         ""             "C:\"    "foo"
//   true
//
// HasTrailingSeparator is true when raw input ends with a separator. ToString()
// re-emits the separator after the last segment (skipped when segments is empty
// -- anchor already ends with it). When Join()ing, LHS inherits
// trailing_separator from RHS. This is useful (and semantically meaningful) in
// distinguishing e.g. '/foo/*/'=dirs from '/foo/*'=all.
//
// Windows local paths may use '/' or '\\' -- whichever is found first will be
// applied to remainder of the normalized path; defaults to '/'.
//
class Path {
 public:
  class JoinedView;

  // Primary Constructor
  static Path FromString(std::string_view raw);

  //! What a caller can tell of a path without parsing it, to skip FromString
  //! where the answer is already there Whether FromString leaves [path] as it
  //! is, a trailing separator aside: a posix path, or a URL with a lowercase
  //! scheme and an authority, that has no query, no empty segment and no "." or
  //! ".." segment
  static bool IsNormalized(std::string_view path);
  //! Whether [name] is one segment of a path
  static bool IsSegment(std::string_view name);
  //! Appends "normal" segments, ignores ".", and consumes trailing segment via
  //! "..", popping "<segment>/..". A ".." with nothing to pop stays in a
  //! relative path and is dropped from an absolute one, which has nothing above
  //! its root
  template<typename Segment>
  static void AppendSegment(std::vector<Segment>& segments,
                            std::string_view segment, bool absolute) {
    if (segment.empty() || segment == ".") {
      return;
    }
    if (segment == "..") {
      if (!segments.empty() && segments.back() != "..") {
        segments.pop_back();
        return;
      }
      if (absolute) {
        return;
      }
    }
    segments.emplace_back(segment);
  }
  //! Whether FromString(path).IsRemote(), parsing no URL
  static bool IsRemote(std::string_view path);
  static std::string_view WithoutQuery(std::string_view path,
                                       bool url_parameters = false) {
    if (path.starts_with("http://") || path.starts_with("https://") ||
        path.starts_with("hf://") || path.starts_with("git://")) {
      return path.substr(0, path.find_first_of("?#"));
    }
    return url_parameters ? path.substr(0, path.find('?')) : path;
  }

  std::string ToString() const;

  // 3 constituent parts of to string -- base + path + trailing separator (IFF
  // path not empty)
  std::string GetBase() const {
    return absl::StrCat(scheme, authority, anchor);
  }
  std::string GetPath() const;  // relative path segments: join(segments, sep),
                                // or "." for empty relative
  std::string GetTrailingSeparator()
    const {  // returns "" or string(1, separator)
    return !segments.empty() && has_trailing_separator
             ? std::string(1, separator)
             : "";
  }
  const std::string& GetScheme() const { return scheme; }
  const std::string& GetAuthority() const { return authority; }
  const std::string& GetAnchor() const { return anchor; }
  char GetSeparator() const { return separator; }

  bool HasScheme() const { return !scheme.empty(); }
  bool HasAuthority() const { return !authority.empty(); }
  bool HasAnchor() const { return !anchor.empty(); }

  bool HasDrive() const { return GetDriveChar() != 0; }
  char GetDriveChar() const;  // returns \0 if no drive

  bool HasTrailingSeparator() const { return has_trailing_separator; }

  bool IsAbsolute() const { return is_absolute; }

  // true for all relative paths, /*,  c:/* (not c:foo), file:/*, \\?\C:\*
  bool IsLocal() const {
    // note: HasDrive() covers UNC locals too!
    return (!IsAbsolute() || !HasScheme() || HasDrive() ||
            absl::StartsWith(scheme, "file:"));
  }

  bool IsRemote() const { return !IsLocal(); }

  const std::vector<std::string>& GetPathSegments() const { return segments; }

  // Join (in several forms)
  Path Join(const Path& rhs) const;
  Path Join(const std::string& rhs) const {
    return Join(Path::FromString(rhs));
  }

  template<typename... Args>
  Path Join(const std::string& first, const Args&... rest) const {
    return Join(first).Join(rest...);
  }

  Path Join(std::span<const std::string> paths) const {
    Path result = *this;
    for (const auto& rhs : paths) {
      result = result.Join(rhs);
    }
    return result;
  }

  Path Parent(int n = 1) const;

  // public convenience - string-to-string normalize
  static std::string Normalize(const std::string& input) {
    return FromString(input).ToString();
  }

 private:
  std::string scheme;
  std::string authority;
  std::string anchor;
  std::vector<std::string> segments;

  char separator = '/';
  bool has_trailing_separator = false;
  bool is_absolute = false;

  template<typename Segment>
  static void Parse(std::string_view raw, Path& parsed,
                    std::vector<Segment>& segments);
  template<typename Segment>
  static void Join(Path& lhs, std::vector<Segment>& segments, const Path& rhs,
                   const std::vector<Segment>& rhs_segments);
  void NormalizeBase();

  static size_t ParseURIScheme(std::string_view input, Path& parsed);
  static size_t ParseFilePathTail(std::string_view input, size_t start,
                                  Path& parsed);
  static size_t ParseFileSchemes(std::string_view input, Path& parsed);
#if defined(_WIN32)
  static size_t ParseUNCScheme(std::string_view input, Path& parsed);
#endif
};

class Path::JoinedView {
 public:
  void Reset(std::string_view raw);
  void Append(std::string_view raw);
  size_t Size() const;
  void Write(std::span<char> out) const;

 private:
  Path _path;
  Path _next;
  std::vector<std::string_view> _segments;
  std::vector<std::string_view> _next_segments;
};

}  // namespace duckdb
