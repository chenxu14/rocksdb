/*
 * SPDX-License-Identifier: BSD-3-Clause
 */

#pragma once

#include "core/FastFS.h"
#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/io_status.h"
#if USE_COROUTINES
#include <queue>
#include "folly/Executor.h"
#include "util/async_file_reader.h"
#endif  // USE_COROUTINES

namespace ROCKSDB_NAMESPACE {

class FastSequentialFile : public FSSequentialFile {
public:
  std::string path_;
  fs_op_context* opCtx_;
  int fd_;
  FastFile* handle_;
  Slice* result_;
  char* scratch_;
  uint32_t len_;
  volatile int seqNo_;
public:
  FastSequentialFile(const std::string& path)
      : path_(path), opCtx_(nullptr), seqNo_(0) {}
  virtual ~FastSequentialFile();

  IOStatus Read(size_t n, const IOOptions& opts, Slice* result,
      char* scratch, IODebugContext* dbg) override;

  IOStatus Skip(uint64_t n) override {
    handle_->pos_ += n;
    return IOStatus::OK();
  }

  IOStatus InvalidateCache(size_t, size_t) override {
    return IOStatus::OK();
  }

  bool use_direct_io() const override {
    // TODO chenxu14 support DIRECT_IO and PositionedRead
    return false;
  }
};

class FastHandle {
public:
  int fd_;
  FSReadRequest* req_;
  Slice* result_;
  fs_op_context* opCtx_ = nullptr;
  FastHandle* next = nullptr;
  std::function<void(FSReadRequest&, void*)> cb;
  void* cb_arg;
  volatile bool done_ = false;
public:
  FastHandle(){}
  void init(int fd, FSReadRequest* req, Slice* res,
      std::function<void(FSReadRequest&, void*)> callback = nullptr,
      void* arg = nullptr) {
    this->fd_ = fd;
    this->req_ = req;
    this->result_ = res;
    this->cb = callback;
    this->cb_arg = arg;
  }
};

class FastRandomAccessFile : public FSRandomAccessFile {
public:
  std::string path_;
  int fd_;
  volatile int seqNo_;
public:
  FastRandomAccessFile(const std::string& path) : path_(path), seqNo_(0) {}
  virtual ~FastRandomAccessFile();

  IOStatus Read(uint64_t offset, size_t n, const IOOptions& opts, Slice* result,
      char* scratch, IODebugContext* dbg) const override;

  IOStatus MultiReadAsync(FSReadRequest* reqs, size_t num_reqs, void* ctx);

  IOStatus ReadAsync(FSReadRequest& req, const IOOptions& opts,
      std::function<void(FSReadRequest&, void*)> cb, void* cb_arg,
      void** io_handle, IOHandleDeleter* del_fn, IODebugContext* dbg);

  IOStatus InvalidateCache(size_t, size_t) override {
    return IOStatus::OK();
  }
};

class FastWritableFile : public FSWritableFile {
public:
  std::string path_;
  int code_;
  fs_op_context* opCtx_;
  int fd_;
  FastFile* handle_;
  uint64_t size_;
  const char* buff_;
  volatile int seqNo_;
public:
  FastWritableFile(const std::string& path)
      : path_(path), code_(0), opCtx_(nullptr), seqNo_(0) {}
  virtual ~FastWritableFile();

  using FSWritableFile::Append;
  IOStatus Append(
      const Slice& data, const IOOptions& opts, IODebugContext* dbg) override;
  IOStatus Truncate(
      uint64_t size, const IOOptions& opts, IODebugContext* dbg) override;
  IOStatus Close(const IOOptions& opts, IODebugContext* dbg) override;
  IOStatus Sync(const IOOptions& opts, IODebugContext* dbg) override;

  IOStatus Flush(const IOOptions&, IODebugContext*) override {
    return IOStatus::OK();
  }

  uint64_t GetFileSize(const IOOptions&, IODebugContext*) override {
    return handle_->inode_->size_;
  }

  bool IsSyncThreadSafe() const override {
    return true;
  }

  IOStatus InvalidateCache(size_t, size_t) override {
    return IOStatus::OK();
  }
};

class FastDirectory : public FSDirectory {
public:
  std::string path_;
  FastInode* inode_;
  volatile int seqNo_;
public:
  FastDirectory(const std::string& path)
      : path_(path), inode_(nullptr), seqNo_(0) {}
  ~FastDirectory() {}
  IOStatus Fsync(const IOOptions&, IODebugContext*) override {
    return IOStatus::OK();
  }
};

class FastFileLock : public FileLock {
public:
  std::string path;
};

#if USE_COROUTINES
struct FollyFuncWrapper {
  folly::Func func;
};

class SpdkExecutor : public folly::Executor {
private:
  std::queue<folly::Func> que;
  struct spdk_poller* poller = nullptr;

public:
  SpdkExecutor();
  ~SpdkExecutor() {
    if (poller) {
      spdk_poller_unregister(&poller);
    }
  }

  void add(folly::Func func) override;

  int pollFuncs() {
    if (que.empty()) {
      return SPDK_POLLER_IDLE;
    }
    while (!que.empty()) {
      que.front()();
      que.pop();
    }
    return SPDK_POLLER_BUSY;
  }
};
#endif  // USE_COROUTINES

}  // namespace ROCKSDB_NAMESPACE
