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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <optional>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/utils/meta/copy_of.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/parser/info/sample_options.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class ExtraOperatorInfo {
 public:
  //! Table index of retained file-filter bindings, reserved above any
  //! binder-generated index
  static constexpr idx_t FILE_FILTER_TABLE_INDEX =
    DConstants::INVALID_INDEX - 1;

  ExtraOperatorInfo() : file_filters(""), sample_options(nullptr) {}
  ExtraOperatorInfo(ExtraOperatorInfo&& extra_info) noexcept = default;
  ExtraOperatorInfo& operator=(ExtraOperatorInfo&& extra_info) noexcept =
    default;

  bool operator==(const ExtraOperatorInfo& other) const {
    return file_filters == other.file_filters &&
           total_files == other.total_files &&
           filtered_files == other.filtered_files &&
           sample_options == other.sample_options;
  }

  //! Filters that have been pushed down into the main file list
  std::string file_filters;
  //! Consumed file predicates with bindings in the unprojected source column
  //! space.
  std::optional<std::vector<std::unique_ptr<Expression>>>
    file_filter_expressions;
  //! Total size of file list
  optional_idx total_files;
  //! Size of file list after applying filters
  optional_idx filtered_files;
  //! Sample options that have been pushed down into the table scan
  std::unique_ptr<SampleOptions> sample_options;

  //! What EXPLAIN shows of the sample and of the files that are left
  template<typename MAP>
  void AddParams(MAP& params) const {
    if (sample_options) {
      params["Sample Method"] =
        absl::StrCat("System: ", sample_options->sample_size.ToString(),
                     sample_options->is_percentage ? "%" : " rows");
    }
    if (!file_filters.empty()) {
      params["File Filters"] = file_filters;
      if (filtered_files.IsValid() && total_files.IsValid()) {
        params["Scanning Files"] =
          absl::StrCat(filtered_files.GetIndex(), "/", total_files.GetIndex());
      }
    }
  }

  ExtraOperatorInfo Copy() const {
    ExtraOperatorInfo copy;
    copy.file_filters = file_filters;
    if (file_filter_expressions) {
      copy.file_filter_expressions =
        irs::utils::CopyOf(*file_filter_expressions);
    }
    copy.total_files = total_files;
    copy.filtered_files = filtered_files;
    copy.sample_options = irs::utils::CopyOf(sample_options);
    return copy;
  }

  void Serialize(Serializer& serializer) const;
  static ExtraOperatorInfo Deserialize(Deserializer& deserializer);
};

}  // namespace duckdb
