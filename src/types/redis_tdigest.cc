/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

#include "redis_tdigest.h"

#include <fmt/format.h>
#include <rocksdb/db.h>
#include <rocksdb/iterator.h>
#include <rocksdb/options.h>
#include <rocksdb/slice.h>
#include <rocksdb/status.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <range/v3/algorithm/minmax.hpp>
#include <range/v3/range/conversion.hpp>
#include <range/v3/view/join.hpp>
#include <range/v3/view/map.hpp>
#include <range/v3/view/transform.hpp>
#include <vector>

#include "commands/error_constants.h"
#include "db_util.h"
#include "encoding.h"
#include "status.h"
#include "storage/redis_db.h"
#include "storage/redis_metadata.h"
#include "types/tdigest.h"

namespace redis {

namespace {
template <bool Reverse, typename Container>
inline decltype(auto) GetCbeginIter(const Container& centroids) {
  if constexpr (Reverse) {
    return centroids.crbegin();
  } else {
    return centroids.cbegin();
  }
}

template <bool Reverse, typename Container>
inline decltype(auto) GetCendIter(const Container& centroids) {
  if constexpr (Reverse) {
    return centroids.crend();
  } else {
    return centroids.cend();
  }
}
}  // namespace

// TODO: It should be replaced by a iteration of the rocksdb iterator
template <bool Reverse>
class DummyCentroids {
 public:
  DummyCentroids(const TDigestMetadata& meta_data, const std::vector<Centroid>& centroids)
      : meta_data_(meta_data), centroids_(centroids) {}
  class Iterator {
   public:
    using IterType = std::conditional_t<Reverse, std::vector<Centroid>::const_reverse_iterator,
                                        std::vector<Centroid>::const_iterator>;
    Iterator(IterType iter, const std::vector<Centroid>& centroids) : iter_(iter), centroids_(centroids) {}
    std::unique_ptr<Iterator> Clone() const {
      if (iter_ != GetCendIter<Reverse>(centroids_)) {
        return std::make_unique<Iterator>(
            std::next(GetCbeginIter<Reverse>(centroids_), std::distance(GetCbeginIter<Reverse>(centroids_), iter_)),
            centroids_);
      }
      return std::make_unique<Iterator>(GetCendIter<Reverse>(centroids_), centroids_);
    }
    bool Next() {
      if (Valid()) {
        std::advance(iter_, 1);
      }
      return iter_ != GetCendIter<Reverse>(centroids_);
    }

    // The Prev function can only be called for item is not cend,
    // because we must guarantee the iterator to be inside the valid range before iteration.
    bool Prev() {
      if (Valid() && iter_ != GetCendIter<Reverse>(centroids_)) {
        std::advance(iter_, -1);
      }
      return Valid();
    }
    bool Valid() const { return iter_ != GetCendIter<Reverse>(centroids_); }
    StatusOr<Centroid> GetCentroid() const {
      if (iter_ == GetCendIter<Reverse>(centroids_)) {
        return {::Status::NotOK, "invalid iterator during decoding tdigest centroid"};
      }
      return *iter_;
    }

   private:
    IterType iter_;
    const std::vector<Centroid>& centroids_;
  };

  std::unique_ptr<Iterator> Begin() const {
    return std::make_unique<Iterator>(GetCbeginIter<Reverse>(centroids_), centroids_);
  }
  std::unique_ptr<Iterator> End() const {
    if (centroids_.empty()) {
      return std::make_unique<Iterator>(GetCendIter<Reverse>(centroids_), centroids_);
    }
    return std::make_unique<Iterator>(std::prev(GetCendIter<Reverse>(centroids_)), centroids_);
  }
  double TotalWeight() const { return static_cast<double>(meta_data_.total_weight); }
  double Min() const { return meta_data_.minimum; }
  double Max() const { return meta_data_.maximum; }
  uint64_t Size() const { return meta_data_.merged_nodes; }

 private:
  const TDigestMetadata& meta_data_;
  const std::vector<Centroid>& centroids_;
};

uint32_t constexpr kMaxElements = 1 * 1024;  // 1k doubles

static uint32_t BufferCapacity(uint32_t compression) { return std::min(compression * 6 + 10, kMaxElements); }

rocksdb::Status TDigest::Create(engine::Context& ctx, const Slice& digest_name, const TDigestCreateOptions& options,
                                bool* exists) {
  if (options.compression > kTDigestMaxCompression) {
    return rocksdb::Status::InvalidArgument(fmt::format("compression should be less than {}", kTDigestMaxCompression));
  }

  auto ns_key = AppendNamespacePrefix(digest_name);
  TDigestMetadata metadata(options.compression, BufferCapacity(options.compression));

  auto status = getMetaDataByNsKey(ctx, ns_key, &metadata);
  *exists = status.ok();
  if (*exists) {
    return rocksdb::Status::InvalidArgument("tdigest already exists");
  }

  if (!status.IsNotFound()) {
    return status;
  }

  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisTDigest);
  if (status = batch->PutLogData(log_data.Encode()); !status.ok()) {
    return status;
  }

  std::string metadata_bytes;
  metadata.Encode(&metadata_bytes);
  if (status = batch->Put(metadata_cf_handle_, ns_key, metadata_bytes); !status.ok()) {
    return status;
  }

  return storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
}

rocksdb::Status TDigest::Add(engine::Context& ctx, const Slice& digest_name, const std::vector<double>& inputs) {
  auto ns_key = AppendNamespacePrefix(digest_name);

  TDigestMetadata metadata;
  if (auto status = getMetaDataByNsKey(ctx, ns_key, &metadata); !status.ok()) {
    return status;
  }

  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisTDigest);
  if (auto status = batch->PutLogData(log_data.Encode()); !status.ok()) {
    return status;
  }

  metadata.total_observations += inputs.size();
  metadata.total_weight += inputs.size();
  auto [buffer_min, buffer_max] = std::minmax_element(inputs.cbegin(), inputs.cend());
  metadata.maximum = std::max(metadata.maximum, *buffer_max);
  metadata.minimum = std::min(metadata.minimum, *buffer_min);

  if (metadata.unmerged_nodes + inputs.size() <= metadata.capacity) {
    if (auto status = appendBuffer(ctx, batch, ns_key, inputs, &metadata); !status.ok()) {
      return status;
    }
    metadata.unmerged_nodes += inputs.size();
  } else {
    if (auto status = mergeCurrentBuffer(ctx, ns_key, batch, &metadata, &inputs); !status.ok()) {
      return status;
    }
  }

  std::string metadata_bytes;
  metadata.Encode(&metadata_bytes);
  if (auto status = batch->Put(metadata_cf_handle_, ns_key, metadata_bytes); !status.ok()) {
    return status;
  }

  return storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
}

rocksdb::Status TDigest::mergeNodes(engine::Context& ctx, const std::string& ns_key, TDigestMetadata* metadata) {
  if (metadata->unmerged_nodes == 0) {
    return rocksdb::Status::OK();
  }

  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisTDigest);
  if (auto status = batch->PutLogData(log_data.Encode()); !status.ok()) {
    return status;
  }

  if (auto status = mergeCurrentBuffer(ctx, ns_key, batch, metadata); !status.ok()) {
    return status;
  }

  std::string metadata_bytes;
  metadata->Encode(&metadata_bytes);
  if (auto status = batch->Put(metadata_cf_handle_, ns_key, metadata_bytes); !status.ok()) {
    return status;
  }

  if (auto status = storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch()); !status.ok()) {
    return status;
  }

  ctx.RefreshLatestSnapshot();
  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::prepareRankData(engine::Context& ctx, const Slice& digest_name, TDigestMetadata& metadata,
                                         std::vector<Centroid>& centroids) {
  auto ns_key = AppendNamespacePrefix(digest_name);
  {
    LockGuard guard(storage_->GetLockManager(), ns_key);

    if (auto status = getMetaDataByNsKey(ctx, ns_key, &metadata); !status.ok()) {
      return status;
    }

    if (metadata.total_observations == 0) {
      return rocksdb::Status::OK();
    }

    if (auto status = mergeNodes(ctx, ns_key, &metadata); !status.ok()) {
      return status;
    }
  }
  return dumpCentroids(ctx, ns_key, metadata, &centroids);
}

rocksdb::Status TDigest::Rank(engine::Context& ctx, const Slice& digest_name, const std::vector<double>& inputs,
                              std::vector<int>* result) {
  TDigestMetadata metadata;
  std::vector<Centroid> centroids;
  if (auto status = prepareRankData(ctx, digest_name, metadata, centroids); !status.ok()) {
    return status;
  }

  if (metadata.total_observations == 0) {
    result->resize(inputs.size(), -2);
    return rocksdb::Status::OK();
  }

  auto dump_centroids = DummyCentroids<false>(metadata, centroids);
  if (auto status = TDigestRank<false>(dump_centroids, inputs, result); !status) {
    return rocksdb::Status::InvalidArgument(status.Msg());
  }
  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::RevRank(engine::Context& ctx, const Slice& digest_name, const std::vector<double>& inputs,
                                 std::vector<int>* result) {
  TDigestMetadata metadata;
  std::vector<Centroid> centroids;
  if (auto status = prepareRankData(ctx, digest_name, metadata, centroids); !status.ok()) {
    return status;
  }

  if (metadata.total_observations == 0) {
    result->resize(inputs.size(), -2);
    return rocksdb::Status::OK();
  }

  auto dump_centroids = DummyCentroids<true>(metadata, centroids);
  if (auto status = TDigestRank<true>(dump_centroids, inputs, result); !status) {
    return rocksdb::Status::InvalidArgument(status.Msg());
  }
  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::ByRevRank(engine::Context& ctx, const Slice& digest_name, const std::vector<int>& inputs,
                                   std::vector<double>* result) {
  TDigestMetadata metadata;
  std::vector<Centroid> centroids;
  if (auto status = prepareRankData(ctx, digest_name, metadata, centroids); !status.ok()) {
    return status;
  }

  if (metadata.total_observations == 0) {
    result->resize(inputs.size(), std::numeric_limits<double>::quiet_NaN());
    return rocksdb::Status::OK();
  }

  auto dump_centroids = DummyCentroids<true>(metadata, centroids);
  if (auto status = TDigestByRank<true>(dump_centroids, inputs, result); !status) {
    return rocksdb::Status::InvalidArgument(status.Msg());
  }
  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::ByRank(engine::Context& ctx, const Slice& digest_name, const std::vector<int>& inputs,
                                std::vector<double>* result) {
  TDigestMetadata metadata;
  std::vector<Centroid> centroids;
  if (auto status = prepareRankData(ctx, digest_name, metadata, centroids); !status.ok()) {
    return status;
  }

  if (metadata.total_observations == 0) {
    result->resize(inputs.size(), std::numeric_limits<double>::quiet_NaN());
    return rocksdb::Status::OK();
  }

  auto dump_centroids = DummyCentroids<false>(metadata, centroids);
  if (auto status = TDigestByRank<false>(dump_centroids, inputs, result); !status) {
    return rocksdb::Status::InvalidArgument(status.Msg());
  }
  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::Quantile(engine::Context& ctx, const Slice& digest_name, const std::vector<double>& qs,
                                  TDigestQuantitleResult* result) {
  auto ns_key = AppendNamespacePrefix(digest_name);
  TDigestMetadata metadata;
  {
    LockGuard guard(storage_->GetLockManager(), ns_key);

    if (auto status = getMetaDataByNsKey(ctx, ns_key, &metadata); !status.ok()) {
      return status;
    }

    if (metadata.total_observations == 0) {
      return rocksdb::Status::OK();
    }

    if (auto status = mergeNodes(ctx, ns_key, &metadata); !status.ok()) {
      return status;
    }
  }

  std::vector<Centroid> centroids;
  if (auto status = dumpCentroids(ctx, ns_key, metadata, &centroids); !status.ok()) {
    return status;
  }

  auto dump_centroids = DummyCentroids<false>(metadata, centroids);

  auto quantile_results = std::vector<double>();
  quantile_results.reserve(qs.size());

  for (auto q : qs) {
    auto status_or_value = TDigestQuantile(dump_centroids, q);
    if (!status_or_value) {
      return rocksdb::Status::InvalidArgument(status_or_value.Msg());
    }
    quantile_results.push_back(*status_or_value);
  }
  result->quantiles = std::move(quantile_results);

  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::Reset(engine::Context& ctx, const Slice& digest_name) {
  auto ns_key = AppendNamespacePrefix(digest_name);

  TDigestMetadata metadata;
  if (auto status = getMetaDataByNsKey(ctx, ns_key, &metadata); !status.ok()) {
    return status;
  }

  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisTDigest);
  if (auto status = batch->PutLogData(log_data.Encode()); !status.ok()) {
    return status;
  }

  metadata.unmerged_nodes = 0;
  metadata.merged_nodes = 0;
  metadata.total_weight = 0;
  metadata.merged_weight = 0;
  metadata.minimum = std::numeric_limits<double>::max();
  metadata.maximum = std::numeric_limits<double>::lowest();
  metadata.total_observations = 0;
  metadata.merge_times = 0;

  std::string metadata_bytes;
  metadata.Encode(&metadata_bytes);

  if (auto status = batch->Put(metadata_cf_handle_, ns_key, metadata_bytes); !status.ok()) {
    return status;
  }

  auto start_key = internalSegmentGuardPrefixKey(metadata, ns_key, SegmentType::kBuffer);
  auto guard_key = internalSegmentGuardPrefixKey(metadata, ns_key, SegmentType::kGuardFlag);

  if (auto status = batch->DeleteRange(cf_handle_, start_key, guard_key); !status.ok()) {
    return status;
  }
  auto status = storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
  return status;
}

rocksdb::Status TDigest::Merge(engine::Context& ctx, const Slice& dest_digest,
                               const std::vector<std::string>& source_digests, const TDigestMergeOptions& options) {
  if (options.compression != 0 && options.compression > kTDigestMaxCompression) {
    return rocksdb::Status::InvalidArgument(fmt::format("compression should be less than {}", kTDigestMaxCompression));
  }

  auto dest_ns_key = AppendNamespacePrefix(dest_digest);

  bool dest_digest_existed = false;
  TDigestMetadata dest_metadata;
  if (auto status = getMetaDataByNsKey(ctx, dest_ns_key, &dest_metadata); !status.ok() && !status.IsNotFound()) {
    return status;
  } else if (status.ok()) {
    dest_digest_existed = true;
    // When dest exists without OVERRIDE flag, we should merge dest's data with sources
    // (Redis behavior: merge into existing sketch instead of returning error)
  }

  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisTDigest);
  if (auto status = batch->PutLogData(log_data.Encode()); !status.ok()) {
    return status;
  }

  uint32_t compression = 0;
  uint64_t total_observations = 0;
  std::vector<CentroidsWithDelta> source_centroids_data;
  source_centroids_data.reserve(source_digests.size());
  // use map to avoid duplicate processing of the same tdigest
  std::map<std::string, const CentroidsWithDelta*> unique_source_centroids;
  for (const auto& tdigest : source_digests) {
    if (auto it = unique_source_centroids.find(tdigest); it != unique_source_centroids.end()) {
      // skip if the tdigest has been processed
      if (it->second != nullptr) {  // only store non-empty centroids
        source_centroids_data.emplace_back(*it->second);
      }
      continue;
    }

    TDigestMetadata metadata;
    std::vector<Centroid> source_centroids;
    auto source_ns_key = AppendNamespacePrefix(tdigest);
    if (auto status = getMetaDataByNsKey(ctx, source_ns_key, &metadata); !status.ok()) {
      if (status.IsNotFound()) {
        return rocksdb::Status::InvalidArgument(fmt::format("{}: {}", errKeyNotFound, tdigest));
      }
      return status;
    }

    if (auto status = getCentroidsForMerge(ctx, source_ns_key, batch, &metadata, &source_centroids); !status.ok()) {
      return status;
    }

    if (!source_centroids.empty()) {
      unique_source_centroids[tdigest] = &source_centroids_data.emplace_back(CentroidsWithDelta{
          .centroids = std::move(source_centroids),
          .delta = metadata.compression,
          .min = metadata.minimum,
          .max = metadata.maximum,
          .total_weight = static_cast<double>(metadata.merged_weight),
      });
    } else {
      unique_source_centroids[tdigest] = nullptr;  // use nullptr as a marker for empty centroids
    }

    total_observations += metadata.total_observations;
    compression = std::max(compression, metadata.compression);
  }

  // Merge dest's existing data if dest exists without OVERRIDE flag
  // (Redis behavior: dest is merged first, then source list is merged,
  // so if dest is in source list, it gets merged twice)
  bool should_merge_dest = dest_digest_existed && !options.override_flag;

  if (should_merge_dest) {
    std::vector<Centroid> dest_centroids;

    if (auto status = getCentroidsForMerge(ctx, dest_ns_key, batch, &dest_metadata, &dest_centroids); !status.ok()) {
      return status;
    }

    if (!dest_centroids.empty()) {
      source_centroids_data.emplace_back(CentroidsWithDelta{
          .centroids = std::move(dest_centroids),
          .delta = dest_metadata.compression,
          .min = dest_metadata.minimum,
          .max = dest_metadata.maximum,
          .total_weight = static_cast<double>(dest_metadata.merged_weight),
      });
      total_observations += dest_metadata.total_observations;
    }
    // Redis behavior: when merging into existing dest without OVERRIDE,
    // keep dest's compression value (ignore sources' compression)
    compression = dest_metadata.compression;
  }

  /*
   * refer to: https://redis.io/docs/latest/commands/tdigest.merge/
   * When COMPRESSION is not specified:
   * - If destination-key does not exist or if OVERRIDE is specified, the compression is set to the maximum value among
   * all source sketches.
   * - If destination-key already exists and OVERRIDE is not specified, its compression is not changed.
   */
  if (options.compression != 0) {
    compression = options.compression;
  }

  auto merged_data = TDigestMerge(source_centroids_data, compression);
  if (!merged_data.IsOK()) {
    return rocksdb::Status::InvalidArgument(merged_data.Msg());
  }

  if (dest_digest_existed) {
    auto start_key = internalSegmentGuardPrefixKey(dest_metadata, dest_ns_key, SegmentType::kBuffer);
    auto guard_key = internalSegmentGuardPrefixKey(dest_metadata, dest_ns_key, SegmentType::kGuardFlag);

    if (auto status = batch->DeleteRange(cf_handle_, start_key, guard_key); !status.ok()) {
      return status;
    }
  }

  dest_metadata.compression = compression;
  dest_metadata.capacity = BufferCapacity(compression);
  dest_metadata.unmerged_nodes = 0;
  dest_metadata.merged_nodes = merged_data->centroids.size();
  dest_metadata.total_weight = static_cast<uint64_t>(merged_data->total_weight);
  dest_metadata.merged_weight = static_cast<uint64_t>(merged_data->total_weight);
  dest_metadata.minimum = merged_data->min;
  dest_metadata.maximum = merged_data->max;
  dest_metadata.merge_times = 0;
  dest_metadata.total_observations = total_observations;

  std::string metadata_bytes;
  dest_metadata.Encode(&metadata_bytes);
  if (auto status = batch->Put(metadata_cf_handle_, dest_ns_key, metadata_bytes); !status.ok()) {
    return status;
  }

  if (auto status = applyNewCentroids(batch, dest_ns_key, dest_metadata, merged_data->centroids); !status.ok()) {
    return status;
  }

  return storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
}

rocksdb::Status TDigest::CDF(engine::Context& ctx, const Slice& digest_name, const std::vector<double>& inputs,
                             TDigestCDFResult* result) {
  auto ns_key = AppendNamespacePrefix(digest_name);
  TDigestMetadata metadata;
  {
    LockGuard guard(storage_->GetLockManager(), ns_key);

    if (auto status = getMetaDataByNsKey(ctx, ns_key, &metadata); !status.ok()) {
      return status;
    }

    if (metadata.total_observations == 0) {
      result->cdf_values = std::vector<double>(inputs.size(), std::numeric_limits<double>::quiet_NaN());
      return rocksdb::Status::OK();
    }

    if (auto status = mergeNodes(ctx, ns_key, &metadata); !status.ok()) {
      return status;
    }
  }

  std::vector<Centroid> centroids;
  if (auto status = dumpCentroids(ctx, ns_key, metadata, &centroids); !status.ok()) {
    return status;
  }

  auto dump_centroids = DummyCentroids<false>(metadata, centroids);
  if (auto status = TDigestCDF(centroids, dump_centroids.Min(), dump_centroids.Max(), dump_centroids.TotalWeight(),
                               inputs, &result->cdf_values);
      !status.IsOK()) {
    return rocksdb::Status::InvalidArgument(status.Msg());
  }
  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::GetMetaData(engine::Context& context, const Slice& digest_name, TDigestMetadata* metadata) {
  auto ns_key = AppendNamespacePrefix(digest_name);
  return Database::GetMetadata(context, {kRedisTDigest}, ns_key, metadata);
}

rocksdb::Status TDigest::GetSnapshotForDump(engine::Context& ctx, const Slice& digest_name, TDigestSnapshot* snapshot) {
  const auto ns_key = AppendNamespacePrefix(digest_name);
  TDigestMetadata metadata;
  auto& data = snapshot->data;
  std::vector<double> buffer;
  {
    // Read metadata, centroids and the pending buffer from the same version.
    LockGuard guard(storage_->GetLockManager(), ns_key);
    if (auto s = getMetaDataByNsKey(ctx, ns_key, &metadata); !s.ok()) return s;
    if (auto s = dumpCentroidsAndBuffer(ctx, ns_key, metadata, &data.centroids, &buffer, nullptr); !s.ok()) return s;
    if (buffer.size() != metadata.unmerged_nodes) return rocksdb::Status::Corruption("missing TDigest buffer");
  }
  data.delta = metadata.compression;
  data.min = metadata.minimum;
  data.max = metadata.maximum;
  data.total_weight = static_cast<double>(metadata.merged_weight);
  snapshot->merge_times = metadata.merge_times;

  // Redis serializes only merged centroids. DUMP must not flush the live digest's buffer.
  if (!buffer.empty()) {
    auto merged = TDigestMerge(buffer, data);
    if (!merged.IsOK()) return rocksdb::Status::InvalidArgument(merged.Msg());
    data.centroids = std::move(merged->centroids);
    data.total_weight = merged->total_weight;
    ++snapshot->merge_times;
  }

  // RedisBloom interpolates below the first centroid using (weight / 2 - 1)
  // as the denominator. Preserve a valid minimum when the first bin spans
  // different values or has weight two, without changing the weighted sum.
  if (!data.centroids.empty()) {
    auto& first = data.centroids.front();
    if (first.weight == 1 || (first.mean == data.min && first.weight > 2)) return rocksdb::Status::OK();
    const double weight = first.weight - 1;
    const double mean = std::min(data.max, std::lerp(first.mean, data.min, -1.0 / weight));
    first = Centroid(data.min, 1);
    auto it = std::upper_bound(data.centroids.begin() + 1, data.centroids.end(), mean,
                               [](double value, const Centroid& c) { return value < c.mean; });
    data.centroids.emplace(it, mean, weight);
  }
  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::Restore(engine::Context& ctx, const Slice& digest_name, const TDigestSnapshot& snapshot,
                                 uint64_t expire_ms) {
  const auto ns_key = AppendNamespacePrefix(digest_name);
  const auto& data = snapshot.data;
  auto compression = static_cast<uint32_t>(data.delta);
  TDigestMetadata metadata(compression, BufferCapacity(compression));
  metadata.expire = expire_ms;
  metadata.minimum = data.min;
  metadata.maximum = data.max;
  metadata.merge_times = snapshot.merge_times;
  metadata.merged_nodes = data.centroids.size();
  metadata.total_weight = static_cast<uint64_t>(data.total_weight);
  metadata.merged_weight = metadata.total_weight;
  metadata.total_observations = metadata.total_weight;

  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisTDigest);
  if (auto s = batch->PutLogData(log_data.Encode()); !s.ok()) return s;
  if (auto s = applyNewCentroids(batch, ns_key, metadata, data.centroids); !s.ok()) return s;
  std::string metadata_bytes;
  metadata.Encode(&metadata_bytes);
  if (auto s = batch->Put(metadata_cf_handle_, ns_key, metadata_bytes); !s.ok()) return s;
  return storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
}

rocksdb::Status TDigest::getMetaDataByNsKey(engine::Context& context, const Slice& ns_key, TDigestMetadata* metadata) {
  return Database::GetMetadata(context, {kRedisTDigest}, ns_key, metadata);
}

rocksdb::Status TDigest::mergeCurrentBuffer(engine::Context& ctx, const std::string& ns_key,
                                            ObserverOrUniquePtr<rocksdb::WriteBatchBase>& batch,
                                            TDigestMetadata* metadata, const std::vector<double>* additional_buffer,
                                            std::vector<Centroid>* dump_centroids) {
  std::vector<Centroid> centroids;
  std::vector<double> buffer;
  centroids.reserve(metadata->merged_nodes);
  buffer.reserve(metadata->unmerged_nodes + (additional_buffer == nullptr ? 0 : additional_buffer->size()));
  if (auto status = dumpCentroidsAndBuffer(ctx, ns_key, *metadata, &centroids, &buffer, &batch); !status.ok()) {
    return status;
  }

  if (additional_buffer != nullptr) {
    std::copy(additional_buffer->cbegin(), additional_buffer->cend(), std::back_inserter(buffer));
  }

  auto merged_centroids = TDigestMerge(buffer, {
                                                   .centroids = centroids,
                                                   .delta = metadata->compression,
                                                   .min = metadata->minimum,
                                                   .max = metadata->maximum,
                                                   .total_weight = static_cast<double>(metadata->merged_weight),
                                               });

  if (!merged_centroids.IsOK()) {
    return rocksdb::Status::InvalidArgument(merged_centroids.Msg());
  }

  if (auto status = applyNewCentroids(batch, ns_key, *metadata, merged_centroids->centroids); !status.ok()) {
    return status;
  }

  metadata->merge_times++;
  metadata->merged_nodes = merged_centroids->centroids.size();
  metadata->unmerged_nodes = 0;
  metadata->merged_weight = static_cast<uint64_t>(merged_centroids->total_weight);

  if (dump_centroids != nullptr) {
    *dump_centroids = std::move(merged_centroids->centroids);
  }

  return rocksdb::Status::OK();
}

std::string TDigest::internalBufferKey(const std::string& ns_key, const TDigestMetadata& metadata) const {
  std::string sub_key;
  PutFixed8(&sub_key, static_cast<uint8_t>(SegmentType::kBuffer));
  return InternalKey(ns_key, sub_key, metadata.version, storage_->IsSlotIdEncoded()).Encode();
}

std::string TDigest::internalKeyFromCentroid(const std::string& ns_key, const TDigestMetadata& metadata,
                                             const Centroid& centroid, uint32_t seq) const {
  std::string sub_key;
  PutFixed8(&sub_key, static_cast<uint8_t>(SegmentType::kCentroids));
  PutDouble(&sub_key, centroid.mean);  // It uses EncodeDoubleToUInt64 and keeps original order of double
  // The tdigest centroids only cares about the weight rather than the mean, so different centroids may have same mean,
  // we should keep them with same original order, this seq id could be discarded in decode
  PutFixed32(&sub_key, seq);
  return InternalKey(ns_key, sub_key, metadata.version, storage_->IsSlotIdEncoded()).Encode();
}

std::string TDigest::internalValueFromCentroid(const Centroid& centroid) {
  std::string value;
  PutDouble(&value, centroid.weight);
  return value;
}

rocksdb::Status TDigest::decodeCentroidFromKeyValue(const rocksdb::Slice& key, const rocksdb::Slice& value,
                                                    Centroid* centroid) const {
  InternalKey ikey(key, storage_->IsSlotIdEncoded());
  auto subkey = ikey.GetSubKey();
  auto type_flg = static_cast<uint8_t>(SegmentType::kGuardFlag);
  if (!GetFixed8(&subkey, &type_flg)) {
    ERROR("corrupted tdigest centroid key, extract type failed");
    return rocksdb::Status::Corruption("corrupted tdigest centroid key");
  }
  if (static_cast<SegmentType>(type_flg) != SegmentType::kCentroids) {
    ERROR("corrupted tdigest centroid key type: {}, expect to be {}", type_flg,
          static_cast<uint8_t>(SegmentType::kCentroids));
    return rocksdb::Status::Corruption("corrupted tdigest centroid key type");
  }
  if (!GetDouble(&subkey, &centroid->mean)) {
    ERROR("corrupted tdigest centroid key, extract mean failed");
    return rocksdb::Status::Corruption("corrupted tdigest centroid key");
  }

  // The seq id after mean is not used in tdigest, but it is used to keep the original order of the centroids, so
  // discard it for simplicity

  if (rocksdb::Slice value_slice = value;  // GetDouble needs a mutable pointer of slice
      !GetDouble(&value_slice, &centroid->weight)) {
    ERROR("corrupted tdigest centroid value, extract weight failed");
    return rocksdb::Status::Corruption("corrupted tdigest centroid value");
  }
  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::appendBuffer(engine::Context& ctx, ObserverOrUniquePtr<rocksdb::WriteBatchBase>& batch,
                                      const std::string& ns_key, const std::vector<double>& inputs,
                                      TDigestMetadata* metadata) {
  // must guard by lock
  auto buffer_key = internalBufferKey(ns_key, *metadata);
  std::string buffer_value;
  if (auto status = storage_->Get(ctx, ctx.GetReadOptions(), cf_handle_, buffer_key, &buffer_value);
      !status.ok() && !status.IsNotFound()) {
    return status;
  }

  for (auto item : inputs) {
    PutDouble(&buffer_value, item);
  }

  if (auto status = batch->Put(cf_handle_, buffer_key, buffer_value); !status.ok()) {
    return status;
  }

  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::dumpCentroidsAndBuffer(engine::Context& ctx, const std::string& ns_key,
                                                const TDigestMetadata& metadata, std::vector<Centroid>* centroids,
                                                std::vector<double>* buffer,
                                                ObserverOrUniquePtr<rocksdb::WriteBatchBase>* clean_after_dump_batch) {
  if (buffer != nullptr) {
    buffer->clear();
    buffer->reserve(metadata.unmerged_nodes);
    auto buffer_key = internalBufferKey(ns_key, metadata);
    std::string buffer_value;
    auto status = storage_->Get(ctx, ctx.GetReadOptions(), cf_handle_, buffer_key, &buffer_value);
    if (!status.ok() && !status.IsNotFound()) {
      return status;
    }

    if (status.ok()) {
      rocksdb::Slice buffer_slice = buffer_value;
      for (uint64_t i = 0; i < metadata.unmerged_nodes; ++i) {
        double tmp_value = std::numeric_limits<double>::quiet_NaN();
        if (!GetDouble(&buffer_slice, &tmp_value)) {
          ERROR("metadata has {} records, but get {} failed", metadata.unmerged_nodes, i);
          return rocksdb::Status::Corruption("corrupted tdigest buffer value");
        }
        buffer->emplace_back(tmp_value);
      }
    }

    if (clean_after_dump_batch != nullptr) {
      if (status = (*clean_after_dump_batch)->Delete(cf_handle_, buffer_key); !status.ok()) {
        return status;
      }
    }
  }

  centroids->clear();
  centroids->reserve(metadata.merged_nodes);

  auto start_key = internalSegmentGuardPrefixKey(metadata, ns_key, SegmentType::kCentroids);
  auto guard_key = internalSegmentGuardPrefixKey(metadata, ns_key, SegmentType::kGuardFlag);

  rocksdb::ReadOptions read_options = ctx.DefaultScanOptions();
  rocksdb::Slice upper_bound(guard_key);
  read_options.iterate_upper_bound = &upper_bound;
  rocksdb::Slice lower_bound(start_key);
  read_options.iterate_lower_bound = &lower_bound;

  auto iter = util::UniqueIterator(ctx, read_options, cf_handle_);
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    Centroid centroid;
    if (auto status = decodeCentroidFromKeyValue(iter->key(), iter->value(), &centroid); !status.ok()) {
      return status;
    }
    centroids->emplace_back(centroid);
    if (clean_after_dump_batch != nullptr) {
      if (auto status = (*clean_after_dump_batch)->Delete(cf_handle_, iter->key()); !status.ok()) {
        return status;
      }
    }
  }

  if (centroids->size() != metadata.merged_nodes) {
    ERROR("metadata has {} merged nodes, but got {}", metadata.merged_nodes, centroids->size());
    return rocksdb::Status::Corruption("centroids count mismatch with metadata");
  }
  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::getCentroidsForMerge(engine::Context& ctx, const std::string& ns_key,
                                              ObserverOrUniquePtr<rocksdb::WriteBatchBase>& batch,
                                              TDigestMetadata* metadata, std::vector<Centroid>* centroids) {
  if (metadata->unmerged_nodes > 0) {
    if (auto status = mergeCurrentBuffer(ctx, ns_key, batch, metadata, nullptr, centroids); !status.ok()) {
      return status;
    }
    std::string metadata_bytes;
    metadata->Encode(&metadata_bytes);
    if (auto status = batch->Put(metadata_cf_handle_, ns_key, metadata_bytes); !status.ok()) {
      return status;
    }
  } else if (metadata->merged_nodes > 0) {
    if (auto status = dumpCentroids(ctx, ns_key, *metadata, centroids); !status.ok()) {
      return status;
    }
  }
  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::applyNewCentroids(ObserverOrUniquePtr<rocksdb::WriteBatchBase>& batch,
                                           const std::string& ns_key, const TDigestMetadata& metadata,
                                           const std::vector<Centroid>& centroids) {
  for (size_t i = 0; i < centroids.size(); ++i) {
    const auto& c = centroids[i];
    auto centroid_key = internalKeyFromCentroid(ns_key, metadata, c, i);
    auto centroid_payload = internalValueFromCentroid(c);
    if (auto status = batch->Put(cf_handle_, centroid_key, centroid_payload); !status.ok()) {
      return status;
    }
  }

  return rocksdb::Status::OK();
}

rocksdb::Status TDigest::TrimmedMean(engine::Context& ctx, const Slice& digest_name, double low_cut_quantile,
                                     double high_cut_quantile, TDigestTrimmedMeanResult* result) {
  auto ns_key = AppendNamespacePrefix(digest_name);
  TDigestMetadata metadata;

  {
    LockGuard guard(storage_->GetLockManager(), ns_key);
    if (auto status = getMetaDataByNsKey(ctx, ns_key, &metadata); !status.ok()) {
      return status;
    }

    if (metadata.total_observations == 0) {
      result->mean.reset();
      return rocksdb::Status::OK();
    }

    if (auto status = mergeNodes(ctx, ns_key, &metadata); !status.ok()) {
      return status;
    }
  }

  // Dump centroids and create DummyCentroids wrapper for TDigest algorithm
  std::vector<Centroid> centroids;
  if (auto status = dumpCentroids(ctx, ns_key, metadata, &centroids); !status.ok()) {
    return status;
  }
  auto dump_centroids = DummyCentroids<false>(metadata, centroids);
  auto trimmed_mean_result = TDigestTrimmedMean(dump_centroids, low_cut_quantile, high_cut_quantile);
  if (!trimmed_mean_result) {
    return rocksdb::Status::InvalidArgument(trimmed_mean_result.Msg());
  }

  result->mean = *trimmed_mean_result;
  return rocksdb::Status::OK();
}

std::string TDigest::internalSegmentGuardPrefixKey(const TDigestMetadata& metadata, const std::string& ns_key,
                                                   SegmentType seg) const {
  std::string prefix_key;
  PutFixed8(&prefix_key, static_cast<uint8_t>(seg));
  return InternalKey(ns_key, prefix_key, metadata.version, storage_->IsSlotIdEncoded()).Encode();
}
}  // namespace redis
