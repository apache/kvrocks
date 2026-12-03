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

#include "cuckoo_filter_page.h"

#include <algorithm>
#include <limits>

#include "common/encoding.h"
#include "cuckoo_filter.h"
#include "storage/redis_db.h"

namespace redis {

namespace {

constexpr size_t kMaxMultiGetPages = kCuckooFilterMaxScanDumpSize / kCuckooFilterDefaultPageSize;

uint32_t GetBucketsPerPage(uint32_t page_size, uint8_t bucket_size) {
  return std::max<uint32_t>(1, page_size / bucket_size);
}

uint32_t GetPageIndex(uint32_t bucket_index, uint32_t buckets_per_page) { return bucket_index / buckets_per_page; }

uint32_t GetBucketOffset(uint32_t bucket_index, uint32_t buckets_per_page, uint8_t bucket_size) {
  return (bucket_index % buckets_per_page) * bucket_size;
}

uint32_t GetExpectedPageSize(uint32_t page_index, uint32_t num_buckets, uint32_t buckets_per_page,
                             uint8_t bucket_size) {
  uint32_t first_bucket = page_index * buckets_per_page;
  uint32_t page_bucket_count = std::min(buckets_per_page, num_buckets - first_bucket);
  return page_bucket_count * bucket_size;
}

std::string GetCuckooPageKey(const Slice &ns_key, uint64_t version, bool slot_id_encoded, uint16_t filter_index,
                             uint32_t page_index) {
  std::string sub_key;
  PutFixed16(&sub_key, filter_index);
  PutFixed32(&sub_key, page_index);
  return InternalKey(ns_key, sub_key, version, slot_id_encoded).Encode();
}

}  // namespace

CuckooDumpPayload::Builder::Builder(uint32_t page_index, std::string *output)
    : page_index_(page_index), output_(output) {}

void CuckooDumpPayload::Builder::AppendPage(const rocksdb::Slice &page) { output_->append(page.data(), page.size()); }

rocksdb::Status CuckooDumpPayload::Builder::AppendSkippedPageIndex(size_t page_index) {
  if (page_index < page_index_ || page_index - page_index_ > std::numeric_limits<uint32_t>::max()) {
    return rocksdb::Status::InvalidArgument("invalid cuckoo filter skipped page index");
  }
  skipped_page_indexes_.push_back(static_cast<uint32_t>(page_index - page_index_));
  return rocksdb::Status::OK();
}

void CuckooDumpPayload::Builder::Encode() {
  for (const uint32_t page_index : skipped_page_indexes_) PutFixed32(output_, page_index);
  PutFixed32(output_, static_cast<uint32_t>(skipped_page_indexes_.size()));
  PutFixed32(output_, page_index_);
}

rocksdb::Status CuckooDumpPayload::Builder::Decode(const rocksdb::Slice &payload, CuckooDumpPayload *decoded) {
  if (payload.size() < 2 * sizeof(uint32_t)) {
    return rocksdb::Status::Corruption("invalid cuckoo filter scan dump payload");
  }

  const uint32_t page_index = DecodeFixed32(payload.data() + payload.size() - sizeof(uint32_t));
  const uint32_t skipped_page_count = DecodeFixed32(payload.data() + payload.size() - 2 * sizeof(uint32_t));
  const size_t metadata_size = payload.size() - 2 * sizeof(uint32_t);
  if (skipped_page_count > metadata_size / sizeof(uint32_t)) {
    return rocksdb::Status::Corruption("invalid cuckoo filter scan dump payload");
  }

  const size_t skipped_page_indexes_size = static_cast<size_t>(skipped_page_count) * sizeof(uint32_t);
  const size_t page_bytes_size = payload.size() - 2 * sizeof(uint32_t) - skipped_page_indexes_size;
  decoded->page_bytes = rocksdb::Slice(payload.data(), page_bytes_size);
  decoded->page_index = page_index;
  decoded->skipped_page_indexes.clear();
  decoded->skipped_page_indexes.reserve(skipped_page_count);
  const char *skipped_page_indexes = payload.data() + page_bytes_size;
  for (uint32_t i = 0; i < skipped_page_count; ++i) {
    decoded->skipped_page_indexes.push_back(DecodeFixed32(skipped_page_indexes + i * sizeof(uint32_t)));
  }
  return rocksdb::Status::OK();
}

CuckooPageCache::CuckooPageCache(engine::Storage *storage, engine::Context &ctx, const Slice &ns_key,
                                 bool slot_id_encoded, uint64_t version, uint8_t bucket_size, uint32_t page_size)
    : storage_(storage),
      ctx_(ctx),
      ns_key_(ns_key.ToString()),
      slot_id_encoded_(slot_id_encoded),
      version_(version),
      bucket_size_(bucket_size),
      page_size_(page_size) {}

rocksdb::Status CuckooPageCache::PrefetchBuckets(uint16_t filter_index, uint32_t num_buckets, uint32_t bucket1_index,
                                                 uint32_t bucket2_index) {
  BucketLocation location1, location2;
  auto s = resolveBucketLocation(filter_index, num_buckets, bucket1_index, &location1);
  if (!s.ok()) return s;
  s = resolveBucketLocation(filter_index, num_buckets, bucket2_index, &location2);
  if (!s.ok()) return s;

  std::vector<BucketLocation> missing_locations;
  if (pages_.find(location1.page_key) == pages_.end()) missing_locations.push_back(location1);
  if (location2.page_key != location1.page_key && pages_.find(location2.page_key) == pages_.end()) {
    missing_locations.push_back(location2);
  }
  return loadPages(missing_locations);
}

rocksdb::Status CuckooPageCache::TryInsertInBucket(uint16_t filter_index, uint32_t num_buckets, uint32_t bucket_index,
                                                   uint8_t fingerprint, bool *inserted) {
  *inserted = false;
  BucketRef bucket;
  auto s = ensureBucketLoaded(filter_index, num_buckets, bucket_index, &bucket);
  if (!s.ok()) return s;

  size_t slot_idx = 0;
  *inserted = tryInsertInBucketRef(bucket, fingerprint, &slot_idx);
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooPageCache::GetBucketSlot(uint16_t filter_index, uint32_t num_buckets, uint32_t bucket_index,
                                               uint32_t slot_idx, uint8_t *fingerprint) {
  if (slot_idx >= bucket_size_) return rocksdb::Status::InvalidArgument("invalid cuckoo filter bucket slot");

  BucketRef bucket;
  auto s = ensureBucketLoaded(filter_index, num_buckets, bucket_index, &bucket);
  if (!s.ok()) return s;
  *fingerprint = getBucketRefSlot(bucket, slot_idx);
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooPageCache::SetBucketSlot(uint16_t filter_index, uint32_t num_buckets, uint32_t bucket_index,
                                               uint32_t slot_idx, uint8_t fingerprint) {
  if (slot_idx >= bucket_size_) return rocksdb::Status::InvalidArgument("invalid cuckoo filter bucket slot");

  BucketRef bucket;
  auto s = ensureBucketLoaded(filter_index, num_buckets, bucket_index, &bucket);
  if (!s.ok()) return s;
  setBucketRefSlot(bucket, slot_idx, fingerprint);
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooPageCache::SetBucketSlotWithUndo(uint16_t filter_index, uint32_t num_buckets,
                                                       uint32_t bucket_index, uint32_t slot_idx, uint8_t fingerprint,
                                                       SlotMutation *mutation) {
  if (slot_idx >= bucket_size_) return rocksdb::Status::InvalidArgument("invalid cuckoo filter bucket slot");

  BucketRef bucket;
  auto s = ensureBucketLoaded(filter_index, num_buckets, bucket_index, &bucket);
  if (!s.ok()) return s;

  mutation->filter_index = filter_index;
  mutation->num_buckets = num_buckets;
  mutation->bucket_index = bucket_index;
  mutation->slot_idx = slot_idx;
  mutation->old_fingerprint = getBucketRefSlot(bucket, slot_idx);
  mutation->page_was_dirty = bucket.page->IsDirty();
  setBucketRefSlot(bucket, slot_idx, fingerprint);
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooPageCache::RestoreBucketSlot(const SlotMutation &mutation) {
  if (mutation.slot_idx >= bucket_size_) {
    return rocksdb::Status::Corruption("invalid cuckoo filter slot mutation");
  }

  BucketLocation location;
  auto s = resolveBucketLocation(mutation.filter_index, mutation.num_buckets, mutation.bucket_index, &location);
  if (!s.ok()) return s;

  auto it = pages_.find(location.page_key);
  if (it == pages_.end()) return rocksdb::Status::Corruption("cuckoo filter slot mutation page is not cached");

  auto offset = location.offset + mutation.slot_idx;
  if (offset >= it->second.data.size()) {
    return rocksdb::Status::Corruption("invalid cuckoo filter slot mutation");
  }

  it->second.data[offset] = static_cast<char>(mutation.old_fingerprint);
  if (!mutation.page_was_dirty && it->second.IsDirty()) {
    it->second.clean_list_iter = clean_page_keys_.insert(clean_page_keys_.end(), it->first);
  }
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooPageCache::ScanPageBytes(const std::vector<DumpPageRange> &ranges, uint32_t first_page_index,
                                               std::string *data) {
  if (ranges.empty() || bucket_size_ == 0) {
    return rocksdb::Status::InvalidArgument("invalid cuckoo filter page range");
  }

  data->clear();
  CuckooDumpPayload::Builder builder(first_page_index, data);
  std::vector<PageRead> reads;
  size_t total_page_count = 0;
  const uint32_t buckets_per_page = GetBucketsPerPage(page_size_, bucket_size_);
  for (size_t range_index = 0; range_index < ranges.size(); ++range_index) {
    const DumpPageRange &range = ranges[range_index];
    if (range.num_buckets == 0) return rocksdb::Status::InvalidArgument("invalid cuckoo filter page range");
    const uint32_t total_pages = (range.num_buckets - 1) / buckets_per_page + 1;
    if (range.page_index > total_pages || range.page_count > total_pages - range.page_index) {
      return rocksdb::Status::InvalidArgument("invalid cuckoo filter page range");
    }
    total_page_count += range.page_count;
  }
  data->reserve(total_page_count * page_size_);
  reads.reserve(total_page_count);
  uint32_t page_index = first_page_index;
  for (size_t range_index = 0; range_index < ranges.size(); ++range_index) {
    const DumpPageRange &range = ranges[range_index];
    for (uint32_t i = 0; i < range.page_count; ++i) {
      const uint32_t current_page_index = range.page_index + i;
      const uint32_t bucket_index = current_page_index * buckets_per_page;
      BucketLocation location;
      auto s = resolveBucketLocation(range.filter_index, range.num_buckets, bucket_index, &location);
      if (!s.ok()) return s;
      reads.push_back({.location = std::move(location), .page_index = page_index});
      ++page_index;
    }
  }

  for (size_t batch_start = 0; batch_start < reads.size(); batch_start += kMaxMultiGetPages) {
    const size_t batch_size = std::min(kMaxMultiGetPages, reads.size() - batch_start);
    auto s = batchGetPageBytes(reads, batch_start, batch_size, &builder);
    if (!s.ok()) return s;
  }
  builder.Encode();
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooPageCache::batchGetPageBytes(const std::vector<PageRead> &reads, size_t start, size_t count,
                                                   CuckooDumpPayload::Builder *builder) {
  std::vector<rocksdb::Slice> keys;
  keys.reserve(count);
  for (size_t i = start; i < start + count; ++i) {
    keys.emplace_back(reads[i].location.page_key);
  }
  std::vector<rocksdb::PinnableSlice> values(count);
  std::vector<rocksdb::Status> statuses(count);
  auto read_options = ctx_.DefaultMultiGetOptions();
  read_options.fill_cache = false;
  storage_->MultiGet(ctx_, read_options, storage_->GetDB()->DefaultColumnFamily(), count, keys.data(), values.data(),
                     statuses.data());
  for (size_t i = 0; i < count; ++i) {
    const PageRead &read = reads[start + i];
    if (statuses[i].IsNotFound()) {
      auto s = builder->AppendSkippedPageIndex(read.page_index);
      if (!s.ok()) return s;
      continue;
    }
    if (!statuses[i].ok()) return statuses[i];
    if (values[i].size() != read.location.expected_page_size) {
      return rocksdb::Status::Corruption("invalid cuckoo filter page size");
    }
    builder->AppendPage(values[i]);
    values[i].Reset();
  }
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooPageCache::WriteBackDirtyPages(rocksdb::WriteBatchBase *batch) {
  for (const auto &entry : pages_) {
    if (!entry.second.IsDirty()) continue;
    if (std::all_of(entry.second.data.begin(), entry.second.data.end(), [](char value) { return value == 0; })) {
      if (entry.second.exists) {
        auto s = batch->Delete(entry.first);
        if (!s.ok()) return s;
      }
      continue;
    }
    auto s = batch->Put(entry.first, entry.second.data);
    if (!s.ok()) return s;
  }
  return rocksdb::Status::OK();
}

void CuckooPageCache::DiscardCleanPages() {
  for (const auto &page_key : clean_page_keys_) {
    pages_.erase(page_key);
  }
  clean_page_keys_.clear();
}

void CuckooPageCache::DiscardCachedPages() {
  pages_.clear();
  clean_page_keys_.clear();
}

rocksdb::Status CuckooPageCache::resolveBucketLocation(uint16_t filter_index, uint32_t num_buckets,
                                                       uint32_t bucket_index, BucketLocation *location) const {
  if (bucket_size_ == 0 || num_buckets == 0 || bucket_index >= num_buckets) {
    return rocksdb::Status::Corruption("invalid cuckoo filter bucket location");
  }

  uint32_t buckets_per_page = GetBucketsPerPage(page_size_, bucket_size_);
  uint32_t page_index = GetPageIndex(bucket_index, buckets_per_page);
  location->page_key = GetCuckooPageKey(ns_key_, version_, slot_id_encoded_, filter_index, page_index);
  location->offset = GetBucketOffset(bucket_index, buckets_per_page, bucket_size_);
  location->expected_page_size = GetExpectedPageSize(page_index, num_buckets, buckets_per_page, bucket_size_);
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooPageCache::ensureBucketLoaded(uint16_t filter_index, uint32_t num_buckets, uint32_t bucket_index,
                                                    BucketRef *bucket) {
  BucketLocation location;
  auto s = resolveBucketLocation(filter_index, num_buckets, bucket_index, &location);
  if (!s.ok()) return s;

  PageEntry *page = nullptr;
  s = loadPage(location, &page);
  if (!s.ok()) return s;

  bucket->page = page;
  bucket->offset = location.offset;
  bucket->size = bucket_size_;
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooPageCache::loadPage(const BucketLocation &location, PageEntry **page) {
  auto iter = pages_.find(location.page_key);
  if (iter != pages_.end()) {
    *page = &iter->second;
    return rocksdb::Status::OK();
  }

  PageEntry page_entry;
  auto s = storage_->Get(ctx_, ctx_.GetReadOptions(), location.page_key, &page_entry.data);
  if (!s.ok() && !s.IsNotFound()) return s;
  page_entry.exists = s.ok();
  s = normalizePage(s, location.expected_page_size, &page_entry);
  if (!s.ok()) return s;

  *page = cachePage(location.page_key, std::move(page_entry));
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooPageCache::loadPages(const std::vector<BucketLocation> &locations) {
  if (locations.empty()) return rocksdb::Status::OK();
  if (locations.size() == 1) {
    PageEntry *page = nullptr;
    return loadPage(locations[0], &page);
  }

  std::vector<rocksdb::Slice> keys;
  keys.reserve(locations.size());
  for (const auto &location : locations) keys.emplace_back(location.page_key);

  std::vector<rocksdb::PinnableSlice> values(locations.size());
  std::vector<rocksdb::Status> statuses(locations.size());
  storage_->MultiGet(ctx_, ctx_.DefaultMultiGetOptions(), storage_->GetDB()->DefaultColumnFamily(), keys.size(),
                     keys.data(), values.data(), statuses.data());

  for (size_t i = 0; i < locations.size(); ++i) {
    PageEntry page_entry;
    if (statuses[i].ok()) {
      page_entry.data.assign(values[i].data(), values[i].size());
      page_entry.exists = true;
    }
    auto s = normalizePage(statuses[i], locations[i].expected_page_size, &page_entry);
    if (!s.ok()) return s;
    cachePage(locations[i].page_key, std::move(page_entry));
  }
  return rocksdb::Status::OK();
}

CuckooPageCache::PageEntry *CuckooPageCache::cachePage(const std::string &page_key, PageEntry &&page) {
  auto [it, inserted] = pages_.emplace(page_key, std::move(page));
  if (inserted) {
    it->second.clean_list_iter = clean_page_keys_.insert(clean_page_keys_.end(), it->first);
  }
  return &it->second;
}

void CuckooPageCache::markDirty(PageEntry *page) {
  if (!page->clean_list_iter) return;
  clean_page_keys_.erase(*page->clean_list_iter);
  page->clean_list_iter.reset();
}

rocksdb::Status CuckooPageCache::normalizePage(const rocksdb::Status &status, uint32_t expected_size, PageEntry *page) {
  if (!status.ok() && !status.IsNotFound()) return status;
  if (status.IsNotFound()) {
    page->data.assign(expected_size, 0);
    return rocksdb::Status::OK();
  }
  if (page->data.size() > expected_size) return rocksdb::Status::Corruption("invalid cuckoo filter page size");
  if (page->data.size() < expected_size) return rocksdb::Status::Corruption("invalid cuckoo filter page size");
  return rocksdb::Status::OK();
}

bool CuckooPageCache::tryInsertInBucketRef(const BucketRef &bucket, uint8_t fingerprint, size_t *slot_idx) {
  for (size_t i = 0; i < bucket.size; ++i) {
    size_t offset = bucket.offset + i;
    if (static_cast<uint8_t>(bucket.page->data[offset]) == 0) {
      bucket.page->data[offset] = static_cast<char>(fingerprint);
      markDirty(bucket.page);
      *slot_idx = i;
      return true;
    }
  }
  return false;
}

uint8_t CuckooPageCache::getBucketRefSlot(const BucketRef &bucket, uint32_t slot_idx) {
  return static_cast<uint8_t>(bucket.page->data[bucket.offset + slot_idx]);
}

void CuckooPageCache::setBucketRefSlot(const BucketRef &bucket, uint32_t slot_idx, uint8_t fingerprint) {
  bucket.page->data[bucket.offset + slot_idx] = static_cast<char>(fingerprint);
  markDirty(bucket.page);
}

rocksdb::Status CuckooPageCache::CountFingerprintInBucket(uint16_t filter_index, uint32_t num_buckets,
                                                          uint32_t bucket_index, uint8_t fingerprint, uint32_t *count) {
  *count = 0;
  BucketRef bucket;
  auto s = ensureBucketLoaded(filter_index, num_buckets, bucket_index, &bucket);
  if (!s.ok()) return s;

  for (size_t i = 0; i < bucket.size; ++i) {
    size_t offset = bucket.offset + i;
    if (static_cast<uint8_t>(bucket.page->data[offset]) == fingerprint) {
      *count += 1;
    }
  }
  return rocksdb::Status::OK();
}

}  // namespace redis
