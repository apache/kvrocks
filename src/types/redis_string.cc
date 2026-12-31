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

#include "redis_string.h"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/string_util.h"
#include "parse_util.h"
#include "storage/redis_metadata.h"
#include "string_util.h"
#include "time_util.h"

namespace redis {

std::vector<rocksdb::Status> String::getRawValues(engine::Context &ctx, const std::vector<Slice> &keys,
                                                  std::vector<std::string> *raw_values) {
  raw_values->clear();

  rocksdb::ReadOptions read_options = ctx.DefaultMultiGetOptions();
  raw_values->resize(keys.size());
  std::vector<rocksdb::Status> statuses(keys.size());
  std::vector<rocksdb::PinnableSlice> pin_values(keys.size());
  storage_->MultiGet(ctx, read_options, metadata_cf_handle_, keys.size(), keys.data(), pin_values.data(),
                     statuses.data());
  for (size_t i = 0; i < keys.size(); i++) {
    if (!statuses[i].ok()) continue;
    (*raw_values)[i].assign(pin_values[i].data(), pin_values[i].size());
    Metadata metadata(kRedisNone, false);
    Slice slice = (*raw_values)[i];
    auto s = ParseMetadataWithStats({kRedisString}, &slice, &metadata);
    if (!s.ok()) {
      statuses[i] = s;
      (*raw_values)[i].clear();
      continue;
    }
  }
  return statuses;
}

rocksdb::Status String::getRawValue(engine::Context &ctx, const std::string &ns_key, std::string *raw_value) {
  raw_value->clear();

  auto s = GetRawMetadata(ctx, ns_key, raw_value);
  if (!s.ok()) return s;

  Metadata metadata(kRedisNone, false);
  Slice slice = *raw_value;
  s = ParseMetadataWithStats({kRedisString}, &slice, &metadata);
  if (!s.ok()) raw_value->clear();
  return s;
}

rocksdb::Status String::getValueAndExpire(engine::Context &ctx, const std::string &ns_key, std::string *value,
                                          uint64_t *expire) {
  value->clear();

  std::string raw_value;
  auto s = getRawValue(ctx, ns_key, &raw_value);
  if (!s.ok()) return s;

  size_t offset = Metadata::GetOffsetAfterExpire(raw_value[0]);
  *value = raw_value.substr(offset);

  if (expire) {
    Metadata metadata(kRedisString, false);
    s = metadata.Decode(raw_value);
    if (!s.ok()) return s;
    *expire = metadata.expire;
  }
  return rocksdb::Status::OK();
}

rocksdb::Status String::getValue(engine::Context &ctx, const std::string &ns_key, std::string *value) {
  return getValueAndExpire(ctx, ns_key, value, nullptr);
}

std::vector<rocksdb::Status> String::getValues(engine::Context &ctx, const std::vector<Slice> &ns_keys,
                                               std::vector<std::string> *values) {
  auto statuses = getRawValues(ctx, ns_keys, values);
  for (size_t i = 0; i < ns_keys.size(); i++) {
    if (!statuses[i].ok()) continue;
    size_t offset = Metadata::GetOffsetAfterExpire((*values)[i][0]);
    (*values)[i] = (*values)[i].substr(offset, (*values)[i].size() - offset);
  }
  return statuses;
}

rocksdb::Status String::updateRawValue(engine::Context &ctx, const std::string &ns_key, const std::string &raw_value) {
  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisString);
  auto s = batch->PutLogData(log_data.Encode());
  if (!s.ok()) return s;
  s = batch->Put(metadata_cf_handle_, ns_key, raw_value);
  if (!s.ok()) return s;
  return storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
}

rocksdb::Status String::Append(engine::Context &ctx, const std::string &user_key, const std::string &value,
                               uint64_t *new_size) {
  *new_size = 0;
  std::string ns_key = AppendNamespacePrefix(user_key);

  std::string raw_value;
  rocksdb::Status s = getRawValue(ctx, ns_key, &raw_value);
  if (!s.ok() && !s.IsNotFound()) return s;
  if (s.IsNotFound()) {
    Metadata metadata(kRedisString, false);
    metadata.Encode(&raw_value);
  }
  raw_value.append(value);
  *new_size = raw_value.size() - Metadata::GetOffsetAfterExpire(raw_value[0]);
  return updateRawValue(ctx, ns_key, raw_value);
}

std::vector<rocksdb::Status> String::MGet(engine::Context &ctx, const std::vector<Slice> &keys,
                                          std::vector<std::string> *values) {
  std::vector<std::string> ns_keys;
  ns_keys.reserve(keys.size());
  for (const auto &key : keys) {
    std::string ns_key = AppendNamespacePrefix(key);
    ns_keys.emplace_back(ns_key);
  }
  std::vector<Slice> slice_keys;
  slice_keys.reserve(ns_keys.size());
  for (const auto &ns_key : ns_keys) {
    slice_keys.emplace_back(ns_key);
  }
  return getValues(ctx, slice_keys, values);
}

rocksdb::Status String::Get(engine::Context &ctx, const std::string &user_key, std::string *value) {
  std::string ns_key = AppendNamespacePrefix(user_key);
  return getValue(ctx, ns_key, value);
}

rocksdb::Status String::GetEx(engine::Context &ctx, const std::string &user_key, std::string *value,
                              std::optional<uint64_t> expire) {
  std::string ns_key = AppendNamespacePrefix(user_key);

  rocksdb::Status s = getValue(ctx, ns_key, value);
  if (!s.ok()) return s;

  std::string raw_data;
  Metadata metadata(kRedisString, false);
  if (expire.has_value()) {
    metadata.expire = expire.value();
  } else {
    // If there is no ttl or persist is false, then skip the following updates.
    return rocksdb::Status::OK();
  }
  metadata.Encode(&raw_data);
  raw_data.append(value->data(), value->size());
  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisString);
  s = batch->PutLogData(log_data.Encode());
  if (!s.ok()) return s;
  s = batch->Put(metadata_cf_handle_, ns_key, raw_data);
  if (!s.ok()) return s;
  s = storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
  if (!s.ok()) return s;
  return rocksdb::Status::OK();
}

rocksdb::Status String::DelEX(engine::Context &ctx, const std::string &user_key, const DelExOption &option,
                              bool &deleted) {
  deleted = false;
  std::string val;
  std::string ns_key = AppendNamespacePrefix(user_key);
  rocksdb::Status s = getValue(ctx, ns_key, &val);
  if (!s.ok()) return s;

  bool matched = false;
  switch (option.type) {
    case DelExOption::NONE:
      matched = true;
      break;
    case DelExOption::IFDEQ:
      matched = util::EqualICase(option.value, util::StringDigest(val));
      break;
    case DelExOption::IFDNE:
      matched = !util::EqualICase(option.value, util::StringDigest(val));
      break;
    case DelExOption::IFEQ:
      matched = option.value == val;
      break;
    case DelExOption::IFNE:
      matched = option.value != val;
      break;
    default:
      return rocksdb::Status::InvalidArgument();
  }
  if (matched) {
    s = storage_->Delete(ctx, storage_->DefaultWriteOptions(), metadata_cf_handle_, ns_key);
    deleted = s.ok();
  }
  return s;
}

rocksdb::Status String::GetSet(engine::Context &ctx, const std::string &user_key, const std::string &new_value,
                               std::optional<std::string> &old_value) {
  auto s =
      Set(ctx, user_key, new_value, {/*expire=*/0, StringSetType::NONE, /*get=*/true, /*keep_ttl=*/false}, old_value);
  return s;
}
rocksdb::Status String::GetDel(engine::Context &ctx, const std::string &user_key, std::string *value) {
  std::string ns_key = AppendNamespacePrefix(user_key);

  rocksdb::Status s = getValue(ctx, ns_key, value);
  if (!s.ok()) return s;

  return storage_->Delete(ctx, storage_->DefaultWriteOptions(), metadata_cf_handle_, ns_key);
}

rocksdb::Status String::Set(engine::Context &ctx, const std::string &user_key, const std::string &value) {
  std::vector<StringPair> pairs{StringPair{user_key, value}};
  return MSet(ctx, pairs);
}

rocksdb::Status String::Set(engine::Context &ctx, const std::string &user_key, const std::string &value,
                            const StringSetArgs &args, std::optional<std::string> &ret) {
  uint64_t expire = 0;
  std::string ns_key = AppendNamespacePrefix(user_key);

  bool need_old_value = args.type != StringSetType::NONE || args.get || args.keep_ttl;
  if (need_old_value) {
    std::string old_value;
    uint64_t old_expire = 0;
    auto s = getValueAndExpire(ctx, ns_key, &old_value, &old_expire);
    if (!s.ok() && !s.IsNotFound() && !s.IsInvalidArgument()) return s;
    // If the existing key is not a string type, enforce expected behaviors:
    if (s.IsInvalidArgument()) {
      // For conditional comparisons (IFEQ/IFNE/IFDEQ/IFDNE), reading the old value is required,
      // so return the underlying WRONGTYPE (InvalidArgument) error.
      if (args.type == StringSetType::IFEQ || args.type == StringSetType::IFNE || args.type == StringSetType::IFDEQ ||
          args.type == StringSetType::IFDNE) {
        return s;
      }
      // For NX option, treat a wrong type as "key exists" so the condition is not met.
      if (args.type == StringSetType::NX) {
        // If GET is also specified, we need to return the WRONGTYPE error
        // because GET requires reading the old value.
        if (args.get) return s;
        ret = std::nullopt;
        return rocksdb::Status::OK();
      }
      // For other options, continue (e.g., XX may still proceed since key exists).
    }
    // GET option
    if (args.get) {
      if (s.IsInvalidArgument()) {
        return s;
      }
      if (s.IsNotFound()) {
        // if GET option given, the key didn't exist before: return nil
        ret = std::nullopt;
      } else {
        // if GET option given: return The previous value of the key.
        ret = std::make_optional(old_value);
      }
    }
    // NX/XX option
    if (args.type == StringSetType::NX && s.ok()) {
      // if NX option given, the key already exist: return nil
      if (!args.get) ret = std::nullopt;
      return rocksdb::Status::OK();
    } else if (args.type == StringSetType::XX && s.IsNotFound()) {
      // if XX option given, the key didn't exist before: return nil
      if (!args.get) ret = std::nullopt;
      return rocksdb::Status::OK();
    } else if (args.type == StringSetType::IFEQ) {
      // condition met only when key exists AND value matches
      bool matched = s.ok() && (old_value == args.cmp_value);
      if (!matched) {
        if (!args.get) ret = std::nullopt;
        return rocksdb::Status::OK();
      }
      if (!args.get) ret = "";
    } else if (args.type == StringSetType::IFNE) {
      // condition not met when key exists AND value matches; key-not-found counts as met
      bool matched = s.ok() && (old_value == args.cmp_value);
      if (matched) {
        if (!args.get) ret = std::nullopt;
        return rocksdb::Status::OK();
      }
      if (!args.get) ret = "";
    } else if (args.type == StringSetType::IFDEQ) {
      // condition met only when key exists AND digest matches (case-insensitive)
      bool matched = s.ok() && util::EqualICase(util::StringDigest(old_value), args.cmp_value);
      if (!matched) {
        if (!args.get) ret = std::nullopt;
        return rocksdb::Status::OK();
      }
      if (!args.get) ret = "";
    } else if (args.type == StringSetType::IFDNE) {
      // condition not met when key exists AND digest matches (case-insensitive); key-not-found counts as met
      bool matched = s.ok() && util::EqualICase(util::StringDigest(old_value), args.cmp_value);
      if (matched) {
        if (!args.get) ret = std::nullopt;
        return rocksdb::Status::OK();
      }
      if (!args.get) ret = "";
    } else {
      // if GET option not given, make ret not nil
      if (!args.get) ret = "";
    }
    if (s.ok() && args.keep_ttl) {
      // if KEEPTTL option given, use the old ttl
      expire = old_expire;
    }
  } else {
    // if no option given, make ret not nil
    if (!args.get) ret = "";
  }

  // Handle expire time
  if (!args.keep_ttl) {
    expire = args.expire;
  }

  // Create new value
  std::string new_raw_value;
  Metadata metadata(kRedisString, false);
  metadata.expire = expire;
  metadata.Encode(&new_raw_value);
  new_raw_value.append(value);
  auto s = updateRawValue(ctx, ns_key, new_raw_value);
  if (!s.ok()) return s;

  ctx.AddKeyspaceEventIfEnabled(kNotifyString, "set", namespace_, user_key);
  return rocksdb::Status::OK();
}

rocksdb::Status String::SetEX(engine::Context &ctx, const std::string &user_key, const std::string &value,
                              uint64_t expire_ms) {
  std::optional<std::string> ret;
  return Set(ctx, user_key, value, {expire_ms, StringSetType::NONE, /*get=*/false, /*keep_ttl=*/false}, ret);
}

rocksdb::Status String::SetNX(engine::Context &ctx, const std::string &user_key, const std::string &value,
                              uint64_t expire_ms, bool *flag) {
  std::optional<std::string> ret;
  auto s = Set(ctx, user_key, value, {expire_ms, StringSetType::NX, /*get=*/false, /*keep_ttl=*/false}, ret);
  *flag = ret.has_value();
  return s;
}

rocksdb::Status String::SetXX(engine::Context &ctx, const std::string &user_key, const std::string &value,
                              uint64_t expire_ms, bool *flag) {
  std::optional<std::string> ret;
  auto s = Set(ctx, user_key, value, {expire_ms, StringSetType::XX, /*get=*/false, /*keep_ttl=*/false}, ret);
  *flag = ret.has_value();
  return s;
}

rocksdb::Status String::SetRange(engine::Context &ctx, const std::string &user_key, size_t offset,
                                 const std::string &value, uint64_t *new_size) {
  std::string ns_key = AppendNamespacePrefix(user_key);

  std::string raw_value;
  rocksdb::Status s = getRawValue(ctx, ns_key, &raw_value);
  if (!s.ok() && !s.IsNotFound()) return s;

  if (s.IsNotFound()) {
    // Return 0 directly instead of storing an empty key when set nothing on a non-existing string.
    if (value.empty()) {
      *new_size = 0;
      return rocksdb::Status::OK();
    }

    Metadata metadata(kRedisString, false);
    metadata.Encode(&raw_value);
  }

  size_t size = raw_value.size();
  size_t header_offset = Metadata::GetOffsetAfterExpire(raw_value[0]);
  offset += header_offset;
  if (offset > size) {
    // padding the value with zero byte while offset is longer than value size
    size_t paddings = offset - size;
    raw_value.append(paddings, '\0');
  }
  if (offset + value.size() >= size) {
    raw_value = raw_value.substr(0, offset);
    raw_value.append(value);
  } else {
    for (size_t i = 0; i < value.size(); i++) {
      raw_value[offset + i] = value[i];
    }
  }
  *new_size = raw_value.size() - header_offset;
  return updateRawValue(ctx, ns_key, raw_value);
}

rocksdb::Status String::IncrBy(engine::Context &ctx, const std::string &user_key, int64_t increment,
                               int64_t *new_value) {
  std::string ns_key = AppendNamespacePrefix(user_key);

  std::string raw_value;
  rocksdb::Status s = getRawValue(ctx, ns_key, &raw_value);
  if (!s.ok() && !s.IsNotFound()) return s;
  if (s.IsNotFound()) {
    Metadata metadata(kRedisString, false);
    metadata.Encode(&raw_value);
  }

  size_t offset = Metadata::GetOffsetAfterExpire(raw_value[0]);
  std::string value = raw_value.substr(offset);
  if (s.ok() && value.empty()) {
    return rocksdb::Status::InvalidArgument("value is not an integer or out of range");
  }

  int64_t n = 0;
  if (!value.empty()) {
    auto parse_result = ParseInt<int64_t>(value, 10);
    if (!parse_result) {
      return rocksdb::Status::InvalidArgument("value is not an integer or out of range");
    }
    if (isspace(value[0])) {
      return rocksdb::Status::InvalidArgument("value is not an integer");
    }
    n = *parse_result;
  }
  if ((increment < 0 && n <= 0 && increment < (LLONG_MIN - n)) ||
      (increment > 0 && n >= 0 && increment > (LLONG_MAX - n))) {
    return rocksdb::Status::InvalidArgument("increment or decrement would overflow");
  }
  n += increment;
  *new_value = n;

  raw_value = raw_value.substr(0, offset);
  raw_value.append(std::to_string(n));
  return updateRawValue(ctx, ns_key, raw_value);
}

rocksdb::Status String::IncrByFloat(engine::Context &ctx, const std::string &user_key, double increment,
                                    double *new_value) {
  std::string ns_key = AppendNamespacePrefix(user_key);

  std::string raw_value;
  rocksdb::Status s = getRawValue(ctx, ns_key, &raw_value);
  if (!s.ok() && !s.IsNotFound()) return s;

  if (s.IsNotFound()) {
    Metadata metadata(kRedisString, false);
    metadata.Encode(&raw_value);
  }
  size_t offset = Metadata::GetOffsetAfterExpire(raw_value[0]);
  std::string value = raw_value.substr(offset);
  double n = 0;
  if (!value.empty()) {
    auto n_stat = ParseFloat(value);
    if (!n_stat || isspace(value[0])) {
      return rocksdb::Status::InvalidArgument("value is not a number");
    }
    n = *n_stat;
  }

  n += increment;
  if (std::isinf(n) || std::isnan(n)) {
    return rocksdb::Status::InvalidArgument("increment would produce NaN or Infinity");
  }
  *new_value = n;

  raw_value = raw_value.substr(0, offset);
  raw_value.append(util::Float2String(n));
  return updateRawValue(ctx, ns_key, raw_value);
}

rocksdb::Status String::MSet(engine::Context &ctx, const std::vector<StringPair> &pairs, StringMSetArgs args,
                             bool *flag = nullptr) {
  if (flag) *flag = false;

  std::vector<uint64_t> expires;
  if (args.type != StringSetType::NONE || args.keep_ttl) {
    expires.resize(pairs.size(), 0);
    for (size_t i = 0; i < pairs.size(); i++) {
      Metadata old_metadata(kRedisNone, false);
      std::string ns_key = AppendNamespacePrefix(pairs[i].key);
      auto s = GetMetadata(ctx, RedisTypes::All(), ns_key, &old_metadata);
      if (!s.ok() && !s.IsNotFound()) return s;
      if (s.ok() && !old_metadata.Expired()) {
        if (args.type == StringSetType::NX) {
          return rocksdb::Status::OK();
        }
        expires[i] = old_metadata.expire;
      } else if (args.type == StringSetType::XX) {
        return rocksdb::Status::OK();
      }
    }
  }

  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisString);
  auto s = batch->PutLogData(log_data.Encode());
  if (!s.ok()) return s;

  for (size_t i = 0; i < pairs.size(); i++) {
    Metadata metadata(kRedisString, false);
    if (args.keep_ttl) {
      if (expires[i] != 0) {
        metadata.expire = expires[i];
      }
    } else {
      metadata.expire = args.expire;
    }
    std::string bytes;
    metadata.Encode(&bytes);
    bytes.append(pairs[i].value.data(), pairs[i].value.size());
    std::string ns_key = AppendNamespacePrefix(pairs[i].key);
    s = batch->Put(metadata_cf_handle_, ns_key, bytes);
    if (!s.ok()) return s;
  }
  s = storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
  if (!s.ok()) return s;

  if (flag) *flag = true;
  return rocksdb::Status::OK();
}

rocksdb::Status String::MSet(engine::Context &ctx, const std::vector<StringPair> &pairs) {
  return MSet(ctx, pairs, {/*expire=*/0, StringSetType::NONE, /*keep_ttl=*/false});
}

rocksdb::Status String::MSetEX(engine::Context &ctx, const std::vector<StringPair> &pairs, StringMSetArgs args,
                               bool *flag) {
  return MSet(ctx, pairs, args, flag);
}

rocksdb::Status String::MSetNX(engine::Context &ctx, const std::vector<StringPair> &pairs, bool *flag) {
  return MSet(ctx, pairs, {/*expire=*/0, StringSetType::NX, /*keep_ttl=*/false}, flag);
}

// Change the value of user_key to a new_value if the current value of the key matches old_value.
// ret will be:
//  1 if the operation is successful
//  -1 if the user_key does not exist
//  0 if the operation fails
rocksdb::Status String::CAS(engine::Context &ctx, const std::string &user_key, const std::string &old_value,
                            const std::string &new_value, uint64_t expire, int *flag) {
  *flag = 0;

  std::string current_value;
  std::string ns_key = AppendNamespacePrefix(user_key);

  rocksdb::Status s = getValue(ctx, ns_key, &current_value);

  if (!s.ok() && !s.IsNotFound()) {
    return s;
  }

  if (s.IsNotFound()) {
    *flag = -1;
    return rocksdb::Status::OK();
  }

  if (old_value == current_value) {
    std::string raw_value;
    Metadata metadata(kRedisString, false);
    metadata.expire = expire;
    metadata.Encode(&raw_value);
    raw_value.append(new_value);
    auto write_status = updateRawValue(ctx, ns_key, raw_value);
    if (!write_status.ok()) {
      return write_status;
    }
    *flag = 1;
  }

  return rocksdb::Status::OK();
}

// Delete a specified user_key if the current value of the user_key matches a specified value.
// For ret, same as CAS.
rocksdb::Status String::CAD(engine::Context &ctx, const std::string &user_key, const std::string &value, int *flag) {
  *flag = 0;

  std::string current_value;
  std::string ns_key = AppendNamespacePrefix(user_key);

  rocksdb::Status s = getValue(ctx, ns_key, &current_value);

  if (!s.ok() && !s.IsNotFound()) {
    return s;
  }

  if (s.IsNotFound()) {
    *flag = -1;
    return rocksdb::Status::OK();
  }

  if (value == current_value) {
    auto delete_status =
        storage_->Delete(ctx, storage_->DefaultWriteOptions(), storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key);
    if (!delete_status.ok()) {
      return delete_status;
    }
    *flag = 1;
  }

  return rocksdb::Status::OK();
}

namespace {

// Limit the full table to 1 MiB, including the empty prefixes.
constexpr size_t kLCSTableMaxCells = 256 * 1024;

void ComputeLCSRow(std::string_view a, std::string_view b, std::vector<uint32_t> &row) {
  row.assign(b.size() + 1, 0);
  for (char c : a) {
    uint32_t diagonal = 0;
    for (size_t j = 1; j <= b.size(); ++j) {
      // row[j - 1] is already in the current row. Save the old row[j] for the next diagonal.
      const uint32_t above = row[j];
      row[j] = c == b[j - 1] ? diagonal + 1 : std::max(above, row[j - 1]);
      diagonal = above;
    }
  }
}

uint32_t LCSLength(std::string_view a, std::string_view b) {
  if (a.size() < b.size()) std::swap(a, b);
  if (b.empty()) return 0;

  std::vector<uint32_t> row;
  ComputeLCSRow(a, b, row);
  return row.back();
}

// Hirschberg-style reconstruction with the same tie-breaking as full-table traceback.
// Each split halves the longer input and uses two rows over the shorter one.
class LCSTraceback {
 public:
  LCSTraceback(StringLCSResult *result, int64_t min_match_len)
      : text_(std::get_if<std::string>(result)),
        indexes_(std::get_if<StringLCSIdxResult>(result)),
        min_match_len_(min_match_len) {}

  void Run(std::string_view a, std::string_view b) {
    trace(a, b, 0, 0);
    if (text_) {
      std::reverse(text_->begin(), text_->end());
    } else {
      emitRange();
    }
  }

 private:
  void emitRange() {
    if (range_.match_len > 0 && range_.match_len >= min_match_len_) {
      indexes_->matches.push_back(range_);
    }
  }

  void match(uint32_t i, uint32_t j, char c) {
    if (text_) {
      text_->push_back(c);
      return;
    }
    ++indexes_->len;
    // A contiguous match can span several subproblems. Filter only completed ranges.
    if (range_.match_len > 0 && range_.a.start == i + 1 && range_.b.start == j + 1) {
      --range_.a.start;
      --range_.b.start;
      ++range_.match_len;
    } else {
      emitRange();
      range_ = {{i, i}, {j, j}, 1};
    }
  }

  void traceTable(std::string_view a, std::string_view b, uint32_t a_start, uint32_t b_start) {
    const auto alen = static_cast<uint32_t>(a.size());
    const auto blen = static_cast<uint32_t>(b.size());
    dp_.assign((alen + 1) * (blen + 1), 0);
    auto lcs = [&](uint32_t i, uint32_t j) -> uint32_t & { return dp_[i * (blen + 1) + j]; };

    for (uint32_t i = 1; i <= alen; ++i) {
      for (uint32_t j = 1; j <= blen; ++j) {
        lcs(i, j) = a[i - 1] == b[j - 1] ? lcs(i - 1, j - 1) + 1 : std::max(lcs(i - 1, j), lcs(i, j - 1));
      }
    }

    if (text_) text_->reserve(dp_.back());
    uint32_t i = alen;
    uint32_t j = blen;
    while (i > 0 && j > 0) {
      if (a[i - 1] == b[j - 1]) {
        --i;
        --j;
        match(a_start + i, b_start + j, a[i]);
      } else if (lcs(i - 1, j) > lcs(i, j - 1)) {
        --i;
      } else {
        --j;
      }
    }
  }

  struct Split {
    uint32_t i;
    uint32_t j;
    uint32_t length;
  };

  Split findSplit(std::string_view a, std::string_view b) {
    const bool transposed = a.size() < b.size();
    if (transposed) std::swap(a, b);
    const auto mid = static_cast<uint32_t>(a.size() / 2);
    ComputeLCSRow(a.substr(0, mid), b, dp_);

    // Each cell below the middle row inherits the column where its traceback first reaches that row.
    // Scores alone cannot distinguish tied splits with different IDX offsets.
    origins_.resize(b.size() + 1);
    std::iota(origins_.begin(), origins_.end(), 0U);
    for (char c : a.substr(mid)) {
      uint32_t diagonal = 0;
      uint32_t diagonal_origin = 0;
      uint32_t left = 0;
      uint32_t left_origin = 0;
      for (size_t j = 1; j <= b.size(); ++j) {
        const uint32_t above = dp_[j];
        const uint32_t above_origin = origins_[j];
        if (c == b[j - 1]) {
          left = diagonal + 1;
          left_origin = diagonal_origin;
        } else {
          // The original traceback goes left on ties. After transposition it must go up.
          const bool take_above = transposed ? above >= left : above > left;
          if (take_above) left_origin = above_origin;
          left = std::max(above, left);
        }
        dp_[j] = left;
        origins_[j] = left_origin;
        diagonal = above;
        diagonal_origin = above_origin;
      }
    }

    const uint32_t column = origins_.back();
    return transposed ? Split{column, mid, dp_.back()} : Split{mid, column, dp_.back()};
  }

  void trace(std::string_view a, std::string_view b, uint32_t a_start, uint32_t b_start) {
    if (a.empty() || b.empty()) return;
    if (a.size() == 1) {
      auto j = b.rfind(a.front());
      if (j != std::string_view::npos) match(a_start, b_start + static_cast<uint32_t>(j), a.front());
      return;
    }
    if (b.size() == 1) {
      auto i = a.rfind(b.front());
      if (i != std::string_view::npos) match(a_start + static_cast<uint32_t>(i), b_start, b.front());
      return;
    }
    if ((a.size() + 1) * (b.size() + 1) <= kLCSTableMaxCells) {
      traceTable(a, b, a_start, b_start);
      return;
    }

    const auto [i, j, length] = findSplit(a, b);
    if (length == 0) return;
    if (text_) text_->reserve(length);

    // Visit the suffix first to preserve the reverse order of IDX ranges.
    trace(a.substr(i), b.substr(j), a_start + i, b_start + j);
    trace(a.substr(0, i), b.substr(0, j), a_start, b_start);
  }

  std::string *text_;
  StringLCSIdxResult *indexes_;
  int64_t min_match_len_;
  StringLCSMatchedRange range_{{}, {}, 0};
  // Reuse the score row as the full table at the leaves.
  std::vector<uint32_t> dp_;
  std::vector<uint32_t> origins_;
};

}  // namespace

rocksdb::Status String::LCS(engine::Context &ctx, const std::string &user_key1, const std::string &user_key2,
                            StringLCSArgs args, StringLCSResult *rst) {
  if (args.type == StringLCSType::LEN) {
    *rst = static_cast<uint32_t>(0);
  } else if (args.type == StringLCSType::IDX) {
    *rst = StringLCSIdxResult{{}, 0};
  } else {
    *rst = std::string{};
  }

  std::string a;
  std::string b;
  std::string ns_key1 = AppendNamespacePrefix(user_key1);
  std::string ns_key2 = AppendNamespacePrefix(user_key2);
  auto s1 = getValue(ctx, ns_key1, &a);
  auto s2 = getValue(ctx, ns_key2, &b);

  if (!s1.ok() && !s1.IsNotFound()) {
    return s1;
  }
  if (!s2.ok() && !s2.IsNotFound()) {
    return s2;
  }
  if (s1.IsNotFound()) a = "";
  if (s2.IsNotFound()) b = "";

  // Detect string truncation or later overflows.
  if (a.length() >= UINT32_MAX - 1 || b.length() >= UINT32_MAX - 1) {
    return rocksdb::Status::InvalidArgument("String too long for LCS");
  }

  auto alen = static_cast<uint32_t>(a.length());
  auto blen = static_cast<uint32_t>(b.length());

  // Keep the full-table limit for all modes since the amount of work is still quadratic.
  const uint64_t dp_size = (alen + 1ULL) * (blen + 1ULL);
  if (dp_size > storage_->GetConfig()->proto_max_bulk_len / sizeof(uint32_t)) {
    return rocksdb::Status::Aborted("Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len");
  }

  if (auto result = std::get_if<uint32_t>(rst)) {
    *result = LCSLength(a, b);
  } else {
    LCSTraceback(rst, args.min_match_len).Run(a, b);
  }
  return rocksdb::Status::OK();
}

rocksdb::Status String::Digest(engine::Context &ctx, const std::string &user_key, std::string *digest) {
  std::string value;
  auto s = Get(ctx, user_key, &value);
  if (!s.ok()) {
    return s;
  }

  *digest = util::StringDigest(value);
  return rocksdb::Status::OK();
}

}  // namespace redis
