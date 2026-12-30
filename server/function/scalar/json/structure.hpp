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
#include <string_view>
#include <utility>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/json/key_image.hpp"
#include "iresearch/utils/json/path.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

struct JSONStructureDescription;
struct DateFormatMap;

//! Sticky ISO-8601 offset observation across refinement vectors and parallel
//! merges (issue #14919)
enum class TimestampOffsetState : uint8_t {
  UNKNOWN = 0,
  WITH_OFFSET = 1,
  WITHOUT_OFFSET = 2,
  MIXED = WITH_OFFSET | WITHOUT_OFFSET,
};

constexpr TimestampOffsetState operator|(TimestampOffsetState a,
                                         TimestampOffsetState b) {
  return static_cast<TimestampOffsetState>(std::to_underlying(a) |
                                           std::to_underlying(b));
}

struct JSONStructureNode {
 public:
  JSONStructureNode() = default;
  explicit JSONStructureNode(std::string_view key);

  JSONStructureNode(JSONStructureNode&& other) noexcept = default;
  ~JSONStructureNode();

  JSONStructureDescription& GetOrCreateDescription(LogicalTypeId type);

  optional_ptr<const JSONStructureNode> Member(std::string_view name) const;
  optional_ptr<const JSONStructureNode> Element() const;
  JSONStructureNode AnyMember() const;
  uint32_t FittingFormats() const;

 private:
  optional_ptr<const JSONStructureDescription> Only(LogicalTypeId type) const;
  JSONStructureDescription& AddDescription(LogicalTypeId type);

 public:
  std::unique_ptr<std::string> key;
  irs::TrackedVector<JSONStructureDescription> descriptions;
  idx_t count = 0;
  idx_t null_count = 0;
};

struct JSONStructureDescription {
 public:
  static constexpr uint32_t EVERY_FORMAT = ~uint32_t(0);
  static constexpr uint32_t NO_LEAF = ~uint32_t(0);

  explicit JSONStructureDescription(const LogicalTypeId type_p)
    : type(type_p) {}
  JSONStructureDescription(JSONStructureDescription&& other) noexcept = default;

  JSONStructureNode& GetOrCreateChild();
  [[gnu::always_inline]] idx_t GetOrCreateChildIndex(std::string_view key,
                                                     idx_t hint) {
    const JSONKeyImage image(key);
    return HasKey(hint, key, image) ? hint : FindOrAddChild(key, image, hint);
  }

 private:
  bool HasKey(idx_t child, std::string_view key,
              const JSONKeyImage& image) const {
    return child < key_images.size() && key_images[child] == image &&
           (image.ShowsWholeKey() || *children[child].key == key);
  }
  idx_t FindOrAddChild(std::string_view key, const JSONKeyImage& image,
                       idx_t hint);

 public:
  //! Type of this description
  LogicalTypeId type = LogicalTypeId::INVALID;
  LogicalTypeId text_type = LogicalTypeId::INVALID;
  //! MIXED clears the timestamp candidates (VARCHAR): neither TIMESTAMPTZ nor
  //! TIMESTAMP is safe
  TimestampOffsetState timestamp_offset_state = TimestampOffsetState::UNKNOWN;
  uint32_t fitting_formats = EVERY_FORMAT;
  uint32_t leaf = NO_LEAF;

  //! Map to children and children
  irs::TrackedFlatHashMap<std::string_view, idx_t> key_map;
  irs::TrackedVector<JSONKeyImage> key_images;
  irs::TrackedVector<JSONStructureNode> children;
};

inline JSONStructureDescription& JSONStructureNode::GetOrCreateDescription(
  LogicalTypeId type) {
  if (descriptions.size() == 1 && descriptions.front().type == type) {
    return descriptions.front();
  }
  return AddDescription(type);
}

struct JSONStructure {
 public:
  static void MergeNodes(JSONStructureNode& merged,
                         const JSONStructureNode& node,
                         bool ignores_case = false);
  static void PreferFittingFormats(
    std::shared_ptr<const JSONStructureNode> node,
    std::shared_ptr<const DateFormatMap>& formats);
  static LogicalType StructureToType(
    ClientContext& context, const JSONStructureNode& node, idx_t max_depth,
    double field_appearance_threshold, idx_t map_inference_threshold,
    idx_t depth = 0, const LogicalType& null_type = LogicalType::JSON());
};

}  // namespace duckdb
