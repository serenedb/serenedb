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

#pragma once

#include <cstddef>
#include <cstdint>

namespace irs::ordering::tuning {

template<typename T>
inline constexpr size_t kComparedItems = sizeof(T) <= 16 ? 20 : 16;
inline constexpr uint32_t kDigitBits = 11;
inline constexpr size_t kTieCost = 10;
inline constexpr size_t kTwoPassItems =
  (size_t{1} << (2 * kDigitBits)) / kTieCost;
inline constexpr int kTextBitsPerRowBit = 3;
inline constexpr size_t kBucketBytes = size_t{1} << 16;
inline constexpr uint32_t kSplitBits = 9;
inline constexpr size_t kCrowdedBytes = size_t{1} << 16;
inline constexpr size_t kCrowdedWays = 12;

inline constexpr size_t kUneven = 32;
inline constexpr size_t kMergedInParts = 512;
inline constexpr size_t kMergedWideInputs = 32;

struct OrderLimits {
  size_t rows_per_break;
  size_t rows_per_break_nearby;
  size_t mixed_pieces;
};

inline constexpr OrderLimits kPositionOrder{64, 16, 2};
inline constexpr OrderLimits kRadixOrder{64, 16, 16};
inline constexpr OrderLimits kRadixWideOrder{64, 16, 32};
inline constexpr OrderLimits kComparedOrder{8, 4, ~size_t{0}};
inline constexpr size_t kOrderLooked = 128;
inline constexpr size_t kOrderRowsPerBreak = 512;
inline constexpr size_t kOrderBreaks = 8;
inline constexpr size_t kOrderSkipped = 8;
inline constexpr size_t kOrderFirm = 4;
inline constexpr size_t kOrderChecked = 16;
inline constexpr size_t kOrderSlack = 256;
inline constexpr size_t kOrderWatched = 32;
inline constexpr size_t kOrderStretch = 32;
inline constexpr size_t kOrderDropped = 16;
inline constexpr size_t kOrderTied = 256;

inline constexpr size_t kRoundRows = size_t{1} << 11;
inline constexpr size_t kRoundBytes = size_t{1} << 20;
inline constexpr size_t kRoundRowsPerInput = 128;
inline constexpr size_t kLeastRoundRowsPerInput = 16;
inline constexpr size_t kRoundSamples = 4;
inline constexpr size_t kRoundSlack = 4;
inline constexpr size_t kRoundExpected = size_t{1} << 9;
inline constexpr size_t kRoundLoaded = size_t{1} << 11;
inline constexpr size_t kRoundAhead = 4;
inline constexpr double kRoundInputCost = 2;
inline constexpr double kStretchCost = 8;
inline constexpr size_t kStretchesWatched = size_t{1} << 8;
inline constexpr size_t kStretchLoaded = 16;
inline constexpr size_t kStretchRoom = size_t{1} << 11;

inline constexpr size_t kExactSamples = 128;
inline constexpr size_t kPartSamples = 16;
inline constexpr size_t kPartRows = size_t{1} << 17;
inline constexpr size_t kPartBytes = size_t{1} << 22;
inline constexpr size_t kLeastPartShare = 8;
inline constexpr size_t kPieceRowsPerPart = 32;
inline constexpr size_t kPartsAhead = 2;

inline constexpr size_t kMovedRow = 96;
inline constexpr size_t kMovedTextRow = 512;
inline constexpr size_t kPaddedShare = 16;
inline constexpr size_t kRowsTogether = size_t{1} << 16;
inline constexpr size_t kLeastTogether = 64;
inline constexpr size_t kPieces = size_t{1} << 10;
inline constexpr size_t kUnitRowBytes = 32;
inline constexpr size_t kUnit = size_t{1} << 20;
inline constexpr size_t kWideUnit = size_t{1} << 24;
inline constexpr size_t kLeastUnit = size_t{1} << 16;
inline constexpr size_t kPage = size_t{1} << 18;
inline constexpr size_t kLeastPage = size_t{1} << 14;
inline constexpr size_t kPagesPerRun = 3;
inline constexpr size_t kPagesHeld = 32;
inline constexpr size_t kMostRuns = 96;
inline constexpr size_t kFirstSpill = 4;
inline constexpr size_t kMostSpill = 16;
inline constexpr size_t kSpillShares = 32;

inline constexpr size_t kMaskedPartition = 256;
inline constexpr size_t kSampledSelect = 600;
inline constexpr size_t kSampledCentral = 5000;

inline constexpr size_t kPositionsTied = size_t{1} << 17;

inline constexpr uint32_t kCountedBits = 16;
inline constexpr size_t kCountedPerRow = 4;
inline constexpr size_t kFrequentLooked = size_t{1} << 9;

inline constexpr size_t kReplayedShare = 3;
inline constexpr size_t kToldShare = 8;

}  // namespace irs::ordering::tuning
