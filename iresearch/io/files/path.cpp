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

#include "iresearch/io/files/path.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <ranges>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

// cleanly handle both separator types
static inline bool IsPathSeparator(char c) { return c == '/' || c == '\\'; }

// Appends "normal" segments, ignores ".", and consumes trailing segment via
// "..", popping "<segment>/.."
static void MaybeAppendSegment(auto& parts, bool absolute,
                               std::string_view part) {
  if (part.empty() || part == ".") {
    return;
  }
  if (part == "..") {
    if (!parts.empty() && parts.back() != "..") {
      parts.pop_back();
      return;
    }
    if (absolute) {
      return;
    }
  }
  parts.emplace_back(part);
}

static void SegmentAndNormalizePath(std::string_view raw, bool absolute,
                                    auto& parts) {
  size_t start = 0;
  for (size_t pos = 0; pos < raw.size(); ++pos) {
    if (IsPathSeparator(raw[pos])) {
      MaybeAppendSegment(parts, absolute, raw.substr(start, pos - start));
      start = pos + 1;
    }
  }
  MaybeAppendSegment(parts, absolute, raw.substr(start));
}

void Path::Parse(std::string_view raw, Path& parsed, auto& parts) {
  parsed.scheme.clear();
  parsed.authority.clear();
  parsed.anchor.clear();
  parsed.is_absolute = false;
  parts.clear();
#if defined(_WIN32)
  const auto first_slash_pos = raw.find_first_of(R"(/\)");
#else
  const auto first_slash_pos = raw.find('/');
#endif
  const auto scheme_pos = raw.find("://");
  const auto drive_leads =
    (false
#if defined(_WIN32)
     || (first_slash_pos == 1 && absl::ascii_isalpha(raw[0]))
#endif
    );
  parsed.separator =
    first_slash_pos == std::string::npos ? '/' : raw[first_slash_pos];

  size_t path_offset;
  if (absl::StartsWith(raw, "file:/")) {
    path_offset = ParseFileSchemes(raw, parsed);
  }
#if defined(_WIN32)
  else if (raw.size() >= 5 && absl::StartsWith(raw, R"(\\)") &&
           raw.find_first_of('\\', 3) != std::string::npos) {
    path_offset = ParseUNCScheme(raw, parsed);
  }
#endif
  else if (scheme_pos != std::string::npos && scheme_pos > 1 &&
           scheme_pos < first_slash_pos && !drive_leads) {
    path_offset = ParseURIScheme(raw, parsed);
  } else {
    path_offset = ParseFilePathTail(raw, 0, parsed);
  }
  parsed.NormalizeBase();
  D_ASSERT(path_offset <= raw.size());
  SegmentAndNormalizePath(raw.substr(path_offset), parsed.IsAbsolute(), parts);
  parsed.has_trailing_separator = !raw.empty() && IsPathSeparator(raw.back());
  D_ASSERT(parsed.HasScheme() || !parsed.HasAuthority());
  D_ASSERT(parsed.anchor.size() <= 4);
}

Path Path::FromString(std::string_view raw) {
  Path parsed;
  Parse(raw, parsed, parsed.segments);
  return parsed;
}

void Path::JoinedView::Reset(std::string_view raw) {
  Parse(raw, _base, _parts);
}

bool Path::IsNormalized(std::string_view path) {
#if defined(_WIN32)
  return false;
#else
  if (path.empty() || path.find_first_of("\\?") != std::string_view::npos ||
      path.starts_with("file:")) {
    return false;
  }
  size_t pos = path[0] == '/' ? 1 : 0;
  const auto scheme_pos = path.find("://");
  if (scheme_pos != std::string_view::npos) {
    if (scheme_pos <= 1 || path.find('/') != scheme_pos + 1) {
      return false;
    }
    for (size_t i = 0; i < scheme_pos; i++) {
      if (path[i] >= 'A' && path[i] <= 'Z') {
        return false;
      }
    }
    const auto authority_pos = scheme_pos + 3;
    const auto authority_end = path.find('/', authority_pos);
    if (authority_end == authority_pos || authority_pos == path.size()) {
      return false;
    }
    pos =
      authority_end == std::string_view::npos ? path.size() : authority_end + 1;
  }
  while (pos < path.size()) {
    const auto end = std::min(path.find('/', pos), path.size());
    const auto size = end - pos;
    if (size == 0 || (path[pos] == '.' &&
                      (size == 1 || (size == 2 && path[pos + 1] == '.')))) {
      return false;
    }
    pos = end + 1;
  }
  return true;
#endif
}

bool Path::IsSegment(std::string_view name) {
  return !name.empty() && name != "." && name != ".." &&
         name.find_first_of("/\\") == std::string_view::npos;
}

bool Path::IsRemote(std::string_view path) {
#if defined(_WIN32)
  return FromString(path).IsRemote();
#else
  // only the URL form gets a scheme from FromString: remote unless it is a file
  // URL
  const auto scheme_pos = path.find("://");
  return scheme_pos != std::string_view::npos && scheme_pos > 1 &&
         path.find('/') == scheme_pos + 1 &&
         !absl::StartsWithIgnoreCase(path, "file:");
#endif
}

std::string_view Path::WithoutQuery(std::string_view path) {
  return IsRemote(path) ? path.substr(0, path.find('?')) : path;
}

static size_t PathSize(const Path& base, const auto& parts) {
  size_t size = base.GetScheme().size() + base.GetAuthority().size() +
                base.GetAnchor().size();
  for (const auto& part : parts) {
    size += part.size() + 1;
  }
  if (!parts.empty() && !base.HasTrailingSeparator()) {
    --size;
  }
  return std::max<size_t>(1, size);
}

static void WritePath(const Path& base, const auto& parts, char* out) {
  auto* pos = absl::c_copy(base.GetScheme(), out);
  pos = absl::c_copy(base.GetAuthority(), pos);
  pos = absl::c_copy(base.GetAnchor(), pos);
  for (size_t i = 0; i < parts.size(); ++i) {
    if (i != 0) {
      *pos++ = base.GetSeparator();
    }
    pos = absl::c_copy(parts[i], pos);
  }
  if (!parts.empty() && base.HasTrailingSeparator()) {
    *pos = base.GetSeparator();
  } else if (pos == out) {
    *pos = '.';
  }
}

static std::string FormatPath(const Path& base, const auto& parts) {
  std::string result;
  result.resize_and_overwrite(PathSize(base, parts),
                              [&](char* out, size_t size) {
                                WritePath(base, parts, out);
                                return size;
                              });
  return result;
}

std::string Path::ToString() const { return FormatPath(*this, segments); }

size_t Path::JoinedView::Size() const { return PathSize(_base, _parts); }

void Path::JoinedView::Write(std::span<char> out) const {
  D_ASSERT(out.size() == Size());
  WritePath(_base, _parts, out.data());
}

std::string Path::GetBase() const {
  return absl::StrCat(scheme, authority, anchor);
}

std::string Path::GetPath() const {
  if (segments.empty()) {
    return (scheme.empty() && anchor.empty()) ? "." : "";
  }
  return absl::StrJoin(segments, std::string_view(&separator, 1));
}

bool Path::HasDrive() const { return GetDriveChar() != 0; }

char Path::GetDriveChar() const {
  const auto size = anchor.size();
  D_ASSERT(size <= 4);
  // must be one of {"C:", "C:\" or "\C:", "\C:\"}; switch on size & ':'
  if (size <= 1) {
    D_ASSERT(size == 0 || IsPathSeparator(anchor[0]));
    return 0;
  } else if (size == 2) {
    return anchor[0];
  } else if (size == 3) {
    return anchor[anchor[1] == ':' ? 0 : 1];
  } else /* (size == 4) */ {
    return anchor[1];
  }
}

void Path::JoinParts(Path& lhs, auto& parts, const Path& rhs,
                     const auto& rhs_parts) {
  if (!rhs.IsAbsolute() && !rhs.HasDrive()) {
    for (const auto& part : rhs_parts) {
      MaybeAppendSegment(parts, lhs.IsAbsolute(), part);
    }
    lhs.has_trailing_separator = rhs.has_trailing_separator;
    return;
  }
#if defined(_WIN32)
  const bool win_local = (lhs.separator == '\\') || lhs.HasDrive();
  const auto auth_is_eq =
    win_local ? absl::EqualsIgnoreCase(lhs.authority, rhs.authority)
              : (lhs.authority == rhs.authority);
  const auto ci_equals = [](std::string_view a, std::string_view b) {
    return absl::EqualsIgnoreCase(a, b);
  };
  const auto seg_prefix =
    win_local ? std::ranges::starts_with(rhs_parts, parts, ci_equals)
              : std::ranges::starts_with(rhs_parts, parts);
#else
  const auto auth_is_eq = (lhs.authority == rhs.authority);
  const auto seg_prefix = std::ranges::starts_with(rhs_parts, parts);
#endif
  if (!auth_is_eq || !seg_prefix || lhs.scheme != rhs.scheme ||
      lhs.anchor != rhs.anchor) {
    throw InvalidInputException(
      "Path: cannot join incompatible paths: \"%s\" onto \"%s\"",
      FormatPath(rhs, rhs_parts), FormatPath(lhs, parts));
  }
  if (parts.size() < rhs_parts.size()) {
    parts = rhs_parts;
  }
  lhs.has_trailing_separator = rhs.has_trailing_separator;
}

void Path::JoinedView::Append(std::string_view raw) {
  Parse(raw, _input, _input_parts);
  JoinParts(_base, _parts, _input, _input_parts);
}

Path Path::Join(const Path& rhs) const {
  Path lhs = *this;
  JoinParts(lhs, lhs.segments, rhs, rhs.segments);
  return lhs;
}

Path Path::Join(const std::string& rhs) const {
  return Join(Path::FromString(rhs));
}

// NOTE: instead of chopping off segments, apply '..'; this guards against traps
// with odd paths (leading .., etc.) to make sure we always handle Parentage
// consistently, at a slight cost of cpu/tmp allocation.
Path Path::Parent(int n) const {
  if (n <= 0) {
    return *this;
  }
  return Join(
    absl::StrJoin(std::views::repeat(std::string_view(".."), n), "/"));
}

// ---------------------------------------------------------------------------
// Private methods (order matches path.hpp)
// ---------------------------------------------------------------------------

void Path::NormalizeBase() {
  // normalize URI schemes to lowercase; UNC prefixes (\\, \\?, \\?\UNC\) are
  // not URI schemes
  if (!scheme.empty() && !IsPathSeparator(scheme[0])) {
    absl::AsciiStrToLower(&scheme);
  }

  if (HasAnchor()) {
    const std::string_view separator_text(&separator, 1);
    const auto leading =
      IsPathSeparator(anchor[0]) ? separator_text : std::string_view();
    auto drive_char = absl::c_find_if_not(anchor, IsPathSeparator);
    if (drive_char == anchor.end()) {
      anchor = leading;
    } else {
      const char drive = absl::ascii_toupper(*drive_char);
      anchor = absl::StrCat(
        leading, std::string_view(&drive, 1), ":",
        IsPathSeparator(anchor.back()) ? separator_text : std::string_view());
    }
  }
}

//
// Parse path (only) proto://authority/path/to/file.txt
// - All URI paths are absolute, and URIs of the form proto://authority will be
// assigned path="/"
// - Not full URI parsing, only for URI paths (e.g., no query, fragment, etc.)
//
size_t Path::ParseURIScheme(std::string_view input, Path& parsed) {
  parsed.is_absolute = true;

  const size_t auth_begin = input.find("://") + 3;
  D_ASSERT(auth_begin >= 4);  // non-empty protocol
  parsed.scheme = input.substr(0, auth_begin);

  const size_t path_begin = input.find('/', auth_begin);
  D_ASSERT(path_begin == std::string::npos || path_begin >= auth_begin);
  parsed.authority = input.substr(auth_begin, path_begin == std::string::npos
                                                ? std::string::npos
                                                : path_begin - auth_begin);
  parsed.anchor = '/';
  return path_begin == std::string::npos ? input.size() : path_begin + 1;
}

size_t Path::ParseFilePathTail(std::string_view input, size_t start,
                               Path& parsed) {
  size_t pos = start;

#if defined(_WIN32)
  if (input.size() >= pos + 2 && input[pos + 1] == ':' &&
      absl::ascii_isalpha(input[pos])) {
    absl::StrAppend(&parsed.anchor, input.substr(pos, 1), ":");
    pos += 2;
  }
#endif

  if (input.size() > pos && IsPathSeparator(input[pos])) {
    parsed.anchor.append(1, parsed.separator);
    parsed.is_absolute = true;
    pos += 1;
  }
  return pos;
}

//
// Parse and normalize file:/{1,3} schemes. See
// https://en.wikipedia.org/wiki/File_URI_scheme and our docs below.
//
// DuckDB supports using the file: protocol. It currently supports the following
// formats:
//
//  file:/some/path (host omitted completely)
//  file:///some/path (empty host)
//  file://localhost/some/path (localhost as host)
//
// Note that the following formats are not supported because they are
// non-standard:
//
//   file:some/relative/path (relative path)
//   file://some/path (double-slash path)
//
// Additionally, the file: protocol does not support remote (non-localhost)
// hosts.
//
size_t Path::ParseFileSchemes(std::string_view input, Path& parsed) {
  parsed.is_absolute = true;

  size_t input_len = input.size();
  size_t path_begin = std::string::npos;
  D_ASSERT(input_len >= 6 && absl::StartsWith(input, "file:/"));

  if (/* file:/// */ input_len >= 8 && input[6] == '/' && input[7] == '/') {
    parsed.scheme = "file://";
    parsed.anchor = "/";
    path_begin = 8;
  } else if (/* file:// */ input_len >= 7 && input[6] == '/') {
    // NOTE: the anchor may be synthesized, so the offset must come from
    // ParseURIScheme, not from the sizes
    path_begin = ParseURIScheme(input, parsed);
    if (!absl::EqualsIgnoreCase(parsed.authority, "localhost")) {
      throw InvalidInputException(
        "Path: file:// scheme only supports localhost authority, got: %s",
        parsed.authority);
    }
  } else /* file:/ */ {
    parsed.scheme = "file:";
    parsed.anchor = "/";
    path_begin = 6;
  }

  D_ASSERT(parsed.scheme == "file:" || parsed.scheme == "file://");
  D_ASSERT(parsed.scheme == "file://" || !parsed.HasAuthority());
  return ParseFilePathTail(input, path_begin, parsed);
}

#if defined(_WIN32)
//
// UNC Scheme as we handle it:
// - scheme = "\\"
// - authority = server\share
// - anchor = "\"
// - path = < the rest >
//
size_t Path::ParseUNCScheme(std::string_view input, Path& parsed) {
  D_ASSERT(input.size() >= 4 && input[0] == '\\' && input[1] == '\\');

  static const char extended_prefix[] = R"(\\?\)";
  static const char extended_unc_prefix[] = R"(\\?\UNC\)";
  const bool extended = absl::StartsWith(input, extended_prefix);
  const bool extended_unc =
    extended && absl::StartsWith(input, extended_unc_prefix);

  parsed.separator = '\\';

  if (extended && !extended_unc) {
    parsed.anchor = '\\';
    parsed.scheme = R"(\\?)";
    return ParseFilePathTail(input, 4, parsed);
  }

  const auto server_begin = extended_unc ? sizeof(extended_unc_prefix) - 1 : 2;
  const auto share_begin = input.find_first_of('\\', server_begin) + 1;
  auto pos = input.find_first_of("/\\", share_begin);
  const auto share_len =
    (pos == std::string::npos ? input.size() : pos) - share_begin;
  if (share_begin - server_begin <= 1 || share_len == 0) {
    throw InvalidInputException("Path: UNC path missing server\\share: %s",
                                input);
  }

  parsed.scheme = extended_unc ? extended_unc_prefix : R"(\\)";
  parsed.authority =
    input.substr(server_begin, share_begin + share_len - server_begin);
  parsed.anchor = '\\';
  parsed.is_absolute = true;
  return (pos == std::string::npos || pos + 1 >= input.size()) ? input.size()
                                                               : pos + 1;
}
#endif

std::string Path::AddSuffixToPath(const std::string& path,
                                  const std::string& suffix) {
  const auto file = WithoutQuery(path);
  return absl::StrCat(file, suffix, std::string_view(path).substr(file.size()));
}

}  // namespace duckdb
