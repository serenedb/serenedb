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

#include "server/storage/backup/label.hpp"

#include <absl/crc/crc32c.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include "server/function/types/pg_lsn.hpp"
#include <string>
#include <vector>

#include "server/storage/backup/pg_control.hpp"

namespace sdb::backup {
namespace {

constexpr std::string_view kStartLocation = "START WAL LOCATION: ";
constexpr std::string_view kFormatKey = "SERENEDB BACKUP FORMAT: ";
constexpr std::string_view kServerKey = "SERENEDB SERVER: ";
constexpr std::string_view kSnapshotKey = "SERENEDB SNAPSHOT: ";
constexpr std::string_view kChecksumKey = "SERENEDB CHECKSUM: ";
constexpr std::string_view kSereneDBPrefix = "SERENEDB ";

std::string Checksum(std::string_view text) {
  return absl::StrFormat("%08X",
                         static_cast<uint32_t>(absl::ComputeCrc32c(text)));
}

absl::Status Malformed(std::string_view line) {
  return absl::InvalidArgumentError(
    absl::StrCat("malformed backup_label line: \"", line, "\""));
}

template<typename... T>
bool ParseFields(std::string_view value, T&... out) {
  const std::vector<std::string_view> parts =
    absl::StrSplit(value, ' ', absl::SkipEmpty());
  if (parts.size() != sizeof...(T)) {
    return false;
  }
  size_t i = 0;
  return (absl::SimpleAtoi(parts[i++], &out) && ...);
}

}  // namespace

std::string WalFileName(uint64_t lsn) {
  const uint64_t segment = lsn / kWalSegmentSize;
  constexpr uint64_t kSegmentsPerId = (uint64_t{1} << 32) / kWalSegmentSize;
  return absl::StrFormat("%08X%08X%08X", kTimeline, segment / kSegmentsPerId,
                         segment % kSegmentsPerId);
}

std::string BuildBackupLabel(std::string_view label, uint64_t start_lsn,
                             const UniqueId& server_id, absl::Time start_time,
                             const Cut& cut) {
  const auto one_line = absl::StrReplaceAll(label, {{"\n", " "}, {"\r", " "}});
  const auto lsn = irs::pg::FormatLsn(start_lsn);
  std::string out = absl::StrCat(
    kStartLocation, lsn, " (file ", WalFileName(start_lsn), ")\n",
    "CHECKPOINT LOCATION: ", lsn, "\n", "BACKUP METHOD: streamed\n",
    "BACKUP FROM: primary\n", "START TIME: ",
    absl::FormatTime("%Y-%m-%d %H:%M:%S UTC", start_time, absl::UTCTimeZone()),
    "\n", "LABEL: ", one_line, "\n", "START TIMELINE: ", kTimeline, "\n",
    kFormatKey, kBackupLabelFormat, "\n", kServerKey, server_id.Hex(), "\n",
    kSnapshotKey, cut.snapshot, "\n");
  absl::StrAppend(&out, kChecksumKey, Checksum(out), "\n");
  return out;
}

absl::StatusOr<BackupLabel> ParseBackupLabel(std::string_view text) {
  const auto checksum_at = text.rfind(kChecksumKey);
  if (checksum_at == std::string_view::npos ||
      (checksum_at != 0 && text[checksum_at - 1] != '\n')) {
    return absl::InvalidArgumentError("backup_label has no checksum line");
  }
  const auto stored = absl::StripTrailingAsciiWhitespace(
    text.substr(checksum_at + kChecksumKey.size()));
  if (stored != Checksum(text.substr(0, checksum_at))) {
    return absl::InvalidArgumentError("backup_label checksum does not match");
  }

  BackupLabel label;
  bool has_start = false;
  bool has_format = false;
  bool has_server = false;
  bool has_snapshot = false;
  for (auto line :
       absl::StrSplit(text.substr(0, checksum_at), '\n', absl::SkipEmpty())) {
    std::string_view value;
    if (absl::StartsWith(line, kStartLocation)) {
      value = line.substr(kStartLocation.size());
      const auto lsn = irs::pg::ParseLsn(value.substr(0, value.find(' ')));
      if (!lsn) {
        return Malformed(line);
      }
      label.start_lsn = *lsn;
      has_start = true;
    } else if (!absl::StartsWith(line, kSereneDBPrefix)) {
      continue;
    } else if (value = line; absl::ConsumePrefix(&value, kFormatKey)) {
      uint32_t format = 0;
      if (!ParseFields(value, format)) {
        return Malformed(line);
      }
      if (format != kBackupLabelFormat) {
        return absl::InvalidArgumentError(
          absl::StrCat("unsupported backup_label format ", format));
      }
      has_format = true;
    } else if (absl::ConsumePrefix(&value, kServerKey)) {
      const auto server_id =
        UniqueId::FromHex(absl::StripAsciiWhitespace(value));
      if (!server_id || !*server_id) {
        return Malformed(line);
      }
      label.server_id = *server_id;
      has_server = true;
    } else if (absl::ConsumePrefix(&value, kSnapshotKey)) {
      label.cut.snapshot = absl::StripAsciiWhitespace(value);
      if (label.cut.snapshot.empty() || label.cut.snapshot == "." ||
          label.cut.snapshot == ".." ||
          label.cut.snapshot.find('/') != std::string::npos) {
        return Malformed(line);
      }
      has_snapshot = true;
    } else {
      return absl::InvalidArgumentError(
        absl::StrCat("unknown backup_label line: \"", line, "\""));
    }
  }
  if (!has_start || !has_format || !has_server || !has_snapshot) {
    return absl::InvalidArgumentError(
      "backup_label is missing a required line");
  }
  return label;
}

}  // namespace sdb::backup
