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

#include <string_view>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/json/path.hpp"

namespace duckdb {

struct JSONStructureDescription;
struct DateFormatMap;

//! Sticky ISO-8601 offset observation across refinement vectors and parallel
//! merges (issue #14919)
enum class TimestampOffsetState : uint8_t {
  UNKNOWN,
  WITH_OFFSET,
  WITHOUT_OFFSET,
  MIXED,
};

struct JSONStructureNode {
 public:
  JSONStructureNode();
  JSONStructureNode(const char* key_ptr, const size_t key_len);

  //! Disable copy constructors
  JSONStructureNode(const JSONStructureNode& other) = delete;
  JSONStructureNode& operator=(const JSONStructureNode&) = delete;
  //! Enable move constructors
  JSONStructureNode(JSONStructureNode&& other) noexcept;
  ~JSONStructureNode();

  JSONStructureDescription& GetOrCreateDescription(LogicalTypeId type);

  bool ContainsVarchar() const;
  void InitializeCandidateTypes(idx_t max_depth,
                                bool convert_strings_to_integers,
                                bool user_specified_timestamp_format = false,
                                idx_t depth = 0);
  void RefineCandidateTypes(const JSONNode* vals[], idx_t val_count,
                            Vector& string_vector, ArenaAllocator& allocator,
                            const DateFormatMap& date_format_map,
                            bool user_specified_timestamp_format = false);

 private:
  void RefineCandidateTypesArray(const JSONNode* vals[], idx_t val_count,
                                 Vector& string_vector,
                                 ArenaAllocator& allocator,
                                 const DateFormatMap& date_format_map,
                                 bool user_specified_timestamp_format);
  void RefineCandidateTypesObject(const JSONNode* vals[], idx_t val_count,
                                  Vector& string_vector,
                                  ArenaAllocator& allocator,
                                  const DateFormatMap& date_format_map,
                                  bool user_specified_timestamp_format);
  void RefineCandidateTypesString(const JSONNode* vals[], idx_t val_count,
                                  Vector& string_vector,
                                  const DateFormatMap& date_format_map,
                                  bool user_specified_timestamp_format);
  void EliminateCandidateTypes(idx_t vec_count, Vector& string_vector,
                               const DateFormatMap& date_format_map,
                               bool user_specified_timestamp_format);
  bool EliminateCandidateFormats(idx_t vec_count, Vector& string_vector,
                                 const Vector& result_vector,
                                 const DateFormatMap& date_format_map);

 public:
  std::unique_ptr<std::string> key;
  bool initialized = false;
  std::vector<JSONStructureDescription> descriptions;
  idx_t count;
  idx_t null_count;
};

struct JSONStructureDescription {
 public:
  explicit JSONStructureDescription(LogicalTypeId type_p);
  //! Disable copy constructors
  JSONStructureDescription(const JSONStructureDescription& other) = delete;
  JSONStructureDescription& operator=(const JSONStructureDescription&) = delete;
  //! Enable move constructors
  JSONStructureDescription(JSONStructureDescription&& other) noexcept;

  JSONStructureNode& GetOrCreateChild();
  JSONStructureNode& GetOrCreateChild(const char* key_ptr, size_t key_size);
  idx_t GetOrCreateChildIndex(const char* key_ptr, size_t key_size, idx_t hint);
  optional_idx FindChild(const char* key_ptr, size_t key_size,
                         idx_t hint) const;

 public:
  //! Type of this description
  LogicalTypeId type = LogicalTypeId::INVALID;
  //! MIXED clears the timestamp candidates (VARCHAR): neither TIMESTAMPTZ nor
  //! TIMESTAMP is safe
  TimestampOffsetState timestamp_offset_state = TimestampOffsetState::UNKNOWN;

  static constexpr uint32_t EVERY_FORMAT = ~uint32_t(0);
  uint32_t fitting_formats = EVERY_FORMAT;

  //! Map to children and children
  irs::containers::FlatHashMap<std::string_view, idx_t> key_map;
  std::vector<JSONStructureNode> children;

  //! Candidate types (if auto-detecting and type == LogicalTypeId::VARCHAR)
  std::vector<LogicalTypeId> candidate_types;
};

struct JSONStructure {
 public:
  static void ExtractStructure(const JSONNode& val, JSONStructureNode& node,
                               bool detect_geojson);
  static void MergeNodes(JSONStructureNode& merged,
                         const JSONStructureNode& node,
                         bool ignores_case = false);
  static void PreferFittingFormats(const JSONStructureNode& node,
                                   DateFormatMap& formats);
  static LogicalType StructureToType(
    ClientContext& context, const JSONStructureNode& node, idx_t max_depth,
    double field_appearance_threshold, idx_t map_inference_threshold,
    idx_t depth = 0, const LogicalType& null_type = LogicalType::JSON());
};

}  // namespace duckdb
