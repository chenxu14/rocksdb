// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#pragma once

#include <vector>
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class MultiGetAsyncContext;
typedef void (*MultiGetCallback)(MultiGetAsyncContext* ctx, int code);

class MultiGetAsyncContext {
public:
  ReadOptions options;
  Status stat;
  std::vector<Slice> keys;
  std::vector<std::string> values;
  std::vector<Status> status;
  MultiGetCallback callback = nullptr;
  void* privateData = nullptr;

  MultiGetAsyncContext(const ReadOptions& opt) : options(opt) {}

  void clear() {
    keys.clear();
    values.clear();
    status.clear();
  }
};

} // namespace ROCKSDB_NAMESPACE
