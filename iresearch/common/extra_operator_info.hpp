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

#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <optional>

#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/parser/parsed_data/sample_options.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/utils/copy_of.hpp"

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
