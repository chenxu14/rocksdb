/*
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "env/io_fastfs.h"
#include "env/composite_env_wrapper.h"

namespace ROCKSDB_NAMESPACE {

bool g_format;
std::string g_bdev;
FastFS* g_fastfs = nullptr;
struct spdk_thread *g_app_thread;
std::vector<FastHandle>* g_handles = nullptr;
FastHandle* g_handles_head = nullptr;
#if USE_COROUTINES
SpdkExecutor* g_executor = nullptr;
#endif  // USE_COROUTINES
volatile bool g_fastfs_ready = false;
volatile bool g_fastfs_start_failure = false;

class ThreadCtx {
public:
  std::string path;
  void* privateData;
  int errCode;
  volatile int seqNo;
public:
  ThreadCtx() : privateData(nullptr), seqNo(0) {}
};
thread_local ThreadCtx threadCtx;

FastHandle* allocIOHandle() {
  FastHandle* handle = g_handles_head;
  if (g_handles_head) {
    g_handles_head = g_handles_head->next;
  }
  return handle;
}

void freeIOHandle(FastHandle* handle) {
  handle->next = g_handles_head;
  g_handles_head = handle;
}

static void rocksdb_shutdown(void) {
#if USE_COROUTINES
  if (g_executor) {
    delete g_executor;
  }
#endif  // USE_COROUTINES
  if (g_fastfs) {
    g_fastfs->unmount();
    SPDK_NOTICELOG("unmount fastfs successfuly.\n");
    g_fastfs = nullptr;
  }
  if (g_handles) {
    delete g_handles;
  }
  spdk_app_stop(0);
}

static void rocksdb_event_cb(
    enum spdk_bdev_event_type type, struct spdk_bdev*, void*) {
  SPDK_NOTICELOG("Unsupported bdev event: type %d\n", type);
}

static void mount_complete(FastFS* fastfs, int code) {
  if (code != 0) {
    SPDK_ERRLOG("mount fastfs failed: %d\n", code);
    g_fastfs_start_failure = true;
    return;
  }
  SPDK_NOTICELOG("mount fastfs successfuly.\n");
  g_app_thread = spdk_get_thread();
  g_fastfs = fastfs;
  // init obj pool
  g_handles = new std::vector<FastHandle>(DEFAULT_POOL_SIZE);
  for (uint64_t i = 0; i < g_handles->size() - 1; i++) {
    (*g_handles)[i].next = &(*g_handles)[i + 1];
  }
  g_handles_head = &(*g_handles)[0];
  // init executor
#if USE_COROUTINES
  g_executor = new SpdkExecutor();
#endif  // USE_COROUTINES
  __sync_synchronize();
  g_fastfs_ready = true;
}

static void format_complete(FastFS* fastfs, int code) {
  if (code != 0) {
    SPDK_ERRLOG("format fastfs failed: %d\n", code);
    g_fastfs_start_failure = true;
    return;
  }
  SPDK_NOTICELOG("format fastfs successfuly, do mount now.\n");
  fastfs->mount(mount_complete);
}

static void fastfs_mount(void* arg) {
  FastFS* fastfs = (FastFS*) arg;
  fs_context_t* fs_context = &FastFS::fs_context;
  int rc = 0;
  fs_context->bdev = NULL;
  fs_context->bdev_desc = NULL;

  SPDK_NOTICELOG("Opening the bdev %s\n", fs_context->bdev_name);
  rc = spdk_bdev_open_ext(fs_context->bdev_name, true, rocksdb_event_cb, NULL,
      &fs_context->bdev_desc);
  if (rc) {
    SPDK_ERRLOG("Could not open bdev: %s\n", fs_context->bdev_name);
    g_fastfs_start_failure = true;
    return;
  }
  fs_context->bdev = spdk_bdev_desc_get_bdev(fs_context->bdev_desc);

  SPDK_NOTICELOG("Opening io channel\n");
  fs_context->bdev_io_channel = spdk_bdev_get_io_channel(fs_context->bdev_desc);
  if (fs_context->bdev_io_channel == NULL) {
    SPDK_ERRLOG("Could not create bdev I/O channel!!\n");
    spdk_bdev_close(fs_context->bdev_desc);
    g_fastfs_start_failure = true;
    return;
  }

  if (g_format) {
    fastfs->format(1024 * 1024/*extentSize*/, format_complete, false/*skipJournal*/);
  } else {
    fastfs->mount(mount_complete);
  }
}

static void* fastfs_init(void* arg) {
  struct spdk_app_opts* opts = reinterpret_cast<struct spdk_app_opts*>(arg);
  FastFS* fastfs = new FastFS(g_bdev.c_str());
  int rc = spdk_app_start(opts, fastfs_mount, fastfs);
  if (rc) {
    g_fastfs_start_failure = true;
  } else {
    spdk_app_fini();
  }
  delete opts;
  delete fastfs;
  pthread_exit(NULL);
}

static void fastfs_open_sequential(void* arg) {
  FastSequentialFile* file = reinterpret_cast<FastSequentialFile*>(arg);
  file->fd_ = g_fastfs->open(file->path_, O_RDONLY);
  file->handle_ = &(*g_fastfs->files)[file->fd_];
  __sync_synchronize();
  file->seqNo_++;
}

static void fastfs_close_sequential(void* arg) {
  FastSequentialFile* file = reinterpret_cast<FastSequentialFile*>(arg);
  g_fastfs->close(file->fd_);
  __sync_synchronize();
  file->seqNo_++;
}

static void seq_read_complete(void* arg, int code) {
  FastSequentialFile* file = reinterpret_cast<FastSequentialFile*>(arg);
  ReadContext* readCtx = reinterpret_cast<ReadContext*>(file->opCtx_->private_data);
  g_fastfs->freeFsOp(file->opCtx_);
  if (code != 0) {
    SPDK_ERRLOG("read file failed: %d\n", code);
    file->result_ = nullptr;
  } else {
    *(file->result_) = Slice(readCtx->read_buff, readCtx->count);
  }
  __sync_synchronize();
  file->seqNo_++;
}

static void fastfs_seq_read(void* arg) {
  FastSequentialFile* file = reinterpret_cast<FastSequentialFile*>(arg);
  fs_op_context* opCtx = g_fastfs->allocFsOp();
  file->opCtx_ = opCtx;
  ReadContext* readCtx = new (opCtx->private_data) ReadContext();
  readCtx->fd = file->fd_;
  readCtx->pread = false;
  readCtx->count = file->len_;
  readCtx->read_buff = file->scratch_;
  opCtx->callback = seq_read_complete;
  opCtx->cb_args = file;
  g_fastfs->read(*opCtx);
}

IOStatus FastSequentialFile::Read(
    size_t size, const IOOptions&, Slice* result, char* scratch, IODebugContext*) {
  len_ = size;
  result_ = result;
  scratch_ = scratch;
  int seqNo = seqNo_;
  spdk_thread_send_msg(g_app_thread, fastfs_seq_read, this);
  while (seqNo_ == seqNo);
  return result_ ? IOStatus::OK() : IOStatus::IOError();
}

FastSequentialFile::~FastSequentialFile() {
  if (g_fastfs) {
    int seqNo = seqNo_;
    spdk_thread_send_msg(g_app_thread, fastfs_close_sequential, this);
    while (seqNo_ == seqNo);
  }
}

static void fastfs_open_random(void* arg) {
  FastRandomAccessFile* file = reinterpret_cast<FastRandomAccessFile*>(arg);
  file->fd_ = g_fastfs->open(file->path_, O_RDONLY);
  __sync_synchronize();
  file->seqNo_++;
}

static void fastfs_close_random(void* arg) {
  FastRandomAccessFile* file = reinterpret_cast<FastRandomAccessFile*>(arg);
  g_fastfs->close(file->fd_);
  __sync_synchronize();
  file->seqNo_++;
}

static void random_read_complete(void* arg, int code) {
  FastHandle* info = reinterpret_cast<FastHandle*>(arg);
  ReadContext* readCtx = reinterpret_cast<ReadContext*>(info->opCtx_->private_data);
  if (code != 0) {
    SPDK_ERRLOG("random read failed: %d\n", code);
    info->req_->status = IOStatus::IOError();
  } else {
    info->req_->status = IOStatus::OK();
    *(info->result_) = Slice(readCtx->read_buff, readCtx->count);
  }
#if USE_COROUTINES
  if (info->cb_arg) { // async read case
    if (info->cb) {
      info->cb(*info->req_, info->cb_arg);
    } else { // async multiread
      AsyncFileReader* reader = reinterpret_cast<AsyncFileReader*>(info->cb_arg);
      reader->IOComplete();
    }
    g_fastfs->freeFsOp(info->opCtx_);
    freeIOHandle(info);
    return;
  }
#endif  // USE_COROUTINES
  g_fastfs->freeFsOp(info->opCtx_);
  __sync_synchronize();
  info->done_ = true;
}

static void fastfs_random_read(void* arg) {
  FastHandle* info = reinterpret_cast<FastHandle*>(arg);
  fs_op_context* opCtx = g_fastfs->allocFsOp();
  info->opCtx_ = opCtx;
  ReadContext* readCtx = new (opCtx->private_data) ReadContext();
  readCtx->fd = info->fd_;
  readCtx->pread = true;
  readCtx->offset = info->req_->offset;
  readCtx->count = info->req_->len;
  readCtx->read_buff = info->req_->scratch;
  opCtx->callback = random_read_complete;
  opCtx->cb_args = info;
  g_fastfs->read(*opCtx);
}

IOStatus FastRandomAccessFile::Read(
    uint64_t offset, size_t n, const IOOptions&, Slice* result,
    char* scratch, IODebugContext*) const {
  if (spdk_get_thread() == g_app_thread) {
    return IOStatus::NotSupported(
        "Reactor thread can only execute asynchronous calls.");
  }
  FSReadRequest req;
  req.offset = offset;
  req.len = n;
  req.scratch = scratch;
  FastHandle info;
  info.init(fd_, &req, result);
  spdk_thread_send_msg(g_app_thread, fastfs_random_read, &info);
  while (!info.done_);
  return req.status;
}

IOStatus FastRandomAccessFile::MultiReadAsync(
    FSReadRequest* reqs, size_t num_reqs, void* ctx) {
  for (size_t i = 0; i < num_reqs; ++i) {
    FastHandle* info = allocIOHandle();
    info->init(fd_, &reqs[i], &reqs[i].result, nullptr/*cb*/, ctx);
    fastfs_random_read(info);
  }
  return IOStatus::OK();
}

IOStatus FastRandomAccessFile::ReadAsync(
    FSReadRequest& req, const IOOptions& /*opts*/,
    std::function<void(FSReadRequest&, void*)> cb, void* cb_arg,
    void** /*io_handle*/, IOHandleDeleter*, IODebugContext*) {
  FastHandle* info = allocIOHandle();
  info->init(fd_, &req, &req.result, cb, cb_arg);
  fastfs_random_read(info);
  return IOStatus::OK();
}

FastRandomAccessFile::~FastRandomAccessFile() {
  if (g_fastfs) {
    int seqNo = seqNo_;
    spdk_thread_send_msg(g_app_thread, fastfs_close_random, this);
    while (seqNo_ == seqNo);
  }
}

static void open_complete(void* arg, int code) {
  FastWritableFile* file = reinterpret_cast<FastWritableFile*>(arg);
  file->code_ = code;
  if (code != 0) {
    SPDK_ERRLOG("open file failed: %d\n", code);
  } else {
    if (file->fd_ == -1) {
      CreateContext* createCtx =
          reinterpret_cast<CreateContext*>(file->opCtx_->private_data);
      file->fd_ = g_fastfs->open(createCtx->ino, O_RDWR);
      g_fastfs->freeFsOp(file->opCtx_);
    }
    file->handle_ = &(*g_fastfs->files)[file->fd_];
  }
  __sync_synchronize();
  file->seqNo_++;
}

static void fastfs_open_writable(void* arg) {
  FastWritableFile* file = reinterpret_cast<FastWritableFile*>(arg);
  file->fd_ = g_fastfs->open(file->path_, O_RDWR);
  int code = 0;
  if (file->fd_ == -1) {
    // file not exist, create it
    size_t last_slash = file->path_.find_last_of("/") + 1;
    std::string parent = file->path_.substr(0, last_slash);
    FastInode* inode = g_fastfs->status(parent);
    if (inode) {
      fs_op_context* opCtx = g_fastfs->allocFsOp();
      file->opCtx_ = opCtx;
      CreateContext* createCtx = new (opCtx->private_data) CreateContext();
      createCtx->parentId = inode->ino_;
      createCtx->name = std::string_view(
          file->path_.data() + last_slash, file->path_.size() - last_slash);
      createCtx->mode = 493;
      createCtx->type = FASTFS_REGULAR_FILE;
      opCtx->callback = open_complete;
      opCtx->cb_args = file;
      return g_fastfs->create(*opCtx);
    }
    code = -1; // parent not exist
  }
  open_complete(file, code);
}

static void fastfs_close_writable(void* arg) {
  FastWritableFile* file = reinterpret_cast<FastWritableFile*>(arg);
  file->code_ = g_fastfs->close(file->fd_);
  __sync_synchronize();
  file->seqNo_++;
}

static void fsync_complete(void* arg, int code) {
  FastWritableFile* file = reinterpret_cast<FastWritableFile*>(arg);
  g_fastfs->freeFsOp(file->opCtx_);
  file->code_ = code;
  if (code != 0) {
    SPDK_ERRLOG("fsync failed: %d\n", code);
  }
  __sync_synchronize();
  file->seqNo_++;
}

static void fastfs_fsync(void* arg) {
  FastWritableFile* file = reinterpret_cast<FastWritableFile*>(arg);
  fs_op_context* opCtx = g_fastfs->allocFsOp();
  file->opCtx_ = opCtx;
  FSyncContext* fsyncCtx = new (opCtx->private_data) FSyncContext();
  fsyncCtx->fd = file->fd_;
  opCtx->callback = fsync_complete;
  opCtx->cb_args = file;
  g_fastfs->fsync(*opCtx);
}

static void truncate_file_complete(void* arg, int code) {
  FastWritableFile* file = reinterpret_cast<FastWritableFile*>(arg);
  g_fastfs->freeFsOp(file->opCtx_);
  file->code_ = code;
  if (code != 0) {
    SPDK_ERRLOG("truncate failed: %d\n", code);
  }
  __sync_synchronize();
  file->seqNo_++;
}

static void fastfs_truncate_file(void* arg) {
  FastWritableFile* file = reinterpret_cast<FastWritableFile*>(arg);
  fs_op_context* opCtx = g_fastfs->allocFsOp();
  file->opCtx_ = opCtx;
  TruncateContext* truncateCtx = new (opCtx->private_data) TruncateContext();
  truncateCtx->ino = file->handle_->inode_->ino_;
  truncateCtx->size = file->size_;
  opCtx->callback = truncate_file_complete;
  opCtx->cb_args = file;
  g_fastfs->truncate(*opCtx);
}

static void append_complete(void* arg, int code) {
  FastWritableFile* file = reinterpret_cast<FastWritableFile*>(arg);
  g_fastfs->freeFsOp(file->opCtx_);
  file->code_ = code;
  if (code != 0) {
    SPDK_ERRLOG("file append failed: %d\n", code);
  }
  __sync_synchronize();
  file->seqNo_++;
}

static void fastfs_append(void* arg) {
  FastWritableFile* file = reinterpret_cast<FastWritableFile*>(arg);
  fs_op_context* opCtx = g_fastfs->allocFsOp();
  file->opCtx_ = opCtx;
  WriteContext* writeCtx = new (opCtx->private_data) WriteContext();
  writeCtx->fd = file->fd_;
  writeCtx->append = true;
  writeCtx->write_buff = file->buff_;
  writeCtx->count = file->size_;
  opCtx->callback = append_complete;
  opCtx->cb_args = file;
  g_fastfs->write(*opCtx);
}

IOStatus FastWritableFile::Close(const IOOptions&, IODebugContext*) {
  int seqNo = seqNo_;
  spdk_thread_send_msg(g_app_thread, fastfs_close_writable, this);
  while (seqNo_ == seqNo);
  handle_ = nullptr;
  return code_ == 0 ? IOStatus::OK() : IOStatus::IOError();
}

IOStatus FastWritableFile::Sync(const IOOptions&, IODebugContext*) {
  int seqNo = seqNo_;
  spdk_thread_send_msg(g_app_thread, fastfs_fsync, this);
  while (seqNo_ == seqNo);
  return code_ == 0 ? IOStatus::OK() : IOStatus::IOError();
}

IOStatus FastWritableFile::Truncate(
    uint64_t size, const IOOptions&, IODebugContext*) {
  size_ = size;
  int seqNo = seqNo_;
  spdk_thread_send_msg(g_app_thread, fastfs_truncate_file, this);
  while (seqNo_ == seqNo);
  return code_ == 0 ? IOStatus::OK() : IOStatus::IOError();
}

IOStatus FastWritableFile::Append(
    const Slice& data, const IOOptions&, IODebugContext*) {
  buff_ = data.data();
  size_ = data.size();
  int seqNo = seqNo_;
  spdk_thread_send_msg(g_app_thread, fastfs_append, this);
  while (seqNo_ == seqNo);
  return code_ == 0 ? IOStatus::OK() : IOStatus::IOError();
}

FastWritableFile::~FastWritableFile() {
  if (handle_ && g_fastfs) {
    int seqNo = seqNo_;
    spdk_thread_send_msg(g_app_thread, fastfs_close_writable, this);
    while (seqNo_ == seqNo);
    handle_ = nullptr;
  }
}

static void fastfs_lookup_directory(void* arg) {
  FastDirectory* dir = reinterpret_cast<FastDirectory*>(arg);
  dir->inode_ = g_fastfs->status(dir->path_);
  __sync_synchronize();
  dir->seqNo_++;
}

static void fastfs_lookup(void* arg) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(arg);
  if (g_fastfs->status(ctx->path)) {
    ctx->errCode = 0;
  } else {
    ctx->errCode = 1; // NotFind
  }
  __sync_synchronize();
  ctx->seqNo++;
}

static void fastfs_readdir(void* arg) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(arg);
  FastInode* inode = g_fastfs->status(ctx->path);
  if (inode) {
    std::vector<std::string>* result =
        reinterpret_cast<std::vector<std::string>*>(ctx->privateData);
    for (auto& inodeId : *(inode->children_)) {
      FastInode& child = (*g_fastfs->inodes)[inodeId];
      result->emplace_back(child.name_);
    }
    ctx->errCode = 0;
  } else {
    ctx->errCode = -1;
  }
  __sync_synchronize();
  ctx->seqNo++;
}

static void delete_file_complete(void* cb_args, int code) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(cb_args);
  if (ctx->privateData) {
    fs_op_context* opCtx = reinterpret_cast<fs_op_context*>(ctx->privateData);
    g_fastfs->freeFsOp(opCtx);
  }
  ctx->errCode = code;
  if (ctx->errCode != 0) {
    SPDK_ERRLOG("delete failed: %d\n", code);
  }
  __sync_synchronize();
  ctx->seqNo++;
}

static void fastfs_delete(void* arg) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(arg);
  FastInode* inode = g_fastfs->status(ctx->path);
  if (inode) {
    fs_op_context* opCtx = g_fastfs->allocFsOp();
    ctx->privateData = opCtx;
    DeleteContext* delCtx = new (opCtx->private_data) DeleteContext();
    delCtx->parentId = inode->parentId_;
    delCtx->name = inode->name_;
    opCtx->callback = delete_file_complete;
    opCtx->cb_args = ctx;
    g_fastfs->remove(*opCtx);
  } else {
    ctx->privateData = nullptr;
    delete_file_complete(ctx, 0); // no need to delete
  }
}

static void truncate_complete(void* cb_args, int code) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(cb_args);
  if (ctx->privateData) {
    fs_op_context* opCtx = reinterpret_cast<fs_op_context*>(ctx->privateData);
    g_fastfs->freeFsOp(opCtx);
  }
  ctx->errCode = code;
  if (ctx->errCode != 0) {
    SPDK_ERRLOG("truncate failed: %d\n", code);
  }
  __sync_synchronize();
  ctx->seqNo++;
}

static void fastfs_truncate(void* arg) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(arg);
  FastInode* inode = g_fastfs->status(ctx->path);
  if (inode) {
    size_t* size = reinterpret_cast<size_t*>(ctx->privateData);
    fs_op_context* opCtx = g_fastfs->allocFsOp();
    ctx->privateData = opCtx;
    TruncateContext* truncateCtx = new (opCtx->private_data) TruncateContext();
    truncateCtx->ino = inode->ino_;
    truncateCtx->size = *size;
    opCtx->callback = truncate_complete;
    opCtx->cb_args = ctx;
    g_fastfs->truncate(*opCtx);
  } else {
    ctx->privateData = nullptr;
    truncate_complete(ctx, -1);
  }
}

static void fastfs_getsize(void* arg) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(arg);
  FastInode* inode = g_fastfs->status(ctx->path);
  if (inode) {
    uint64_t* size = reinterpret_cast<size_t*>(ctx->privateData);
    *size = inode->size_;
    ctx->errCode = 0;
  } else {
    ctx->errCode = -1;
  }
  __sync_synchronize();
  ctx->seqNo++;
}

static void fastfs_status(void* arg) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(arg);
  FastInode* inode = g_fastfs->status(ctx->path);
  if (inode) {
    bool* is_dir = reinterpret_cast<bool*>(ctx->privateData);
    *is_dir = (inode->type_ == FASTFS_DIR);
    ctx->errCode = 0;
  } else {
    ctx->errCode = -1;
  }
  __sync_synchronize();
  ctx->seqNo++;
}

static void mkdir_complete(void* cb_args, int code) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(cb_args);
  ctx->errCode = code;
  if (ctx->errCode != 0) {
    SPDK_ERRLOG("mkdir failed: %d\n", code);
  }
  __sync_synchronize();
  ctx->seqNo++;
}

static void fastfs_mkdir(void* arg) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(arg);
  if (ctx->privateData && g_fastfs->status(ctx->path)) {
    return mkdir_complete(ctx, -1); // target dir already exist
  }
  g_fastfs->createRecursive(ctx->path, mkdir_complete, ctx);
}

static void lock_complete(void* cb_args, int code) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(cb_args);
  FileLock** lock = reinterpret_cast<FileLock**>(ctx->privateData);
  ctx->errCode = code;
  if (ctx->errCode != 0) {
    SPDK_ERRLOG("lock failed: %d\n", code);
    *lock = nullptr;
  } else {
    FastFileLock* my_lock = new FastFileLock;
    my_lock->path = ctx->path;
    *lock = my_lock;
  }
  __sync_synchronize();
  ctx->seqNo++;
}

static void fastfs_lock(void* arg) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(arg);
  if (g_fastfs->status(ctx->path)) {
    return lock_complete(ctx, -1);
  }
  g_fastfs->createRecursive(ctx->path, lock_complete, ctx);
}

static void unlock_complete(void* cb_args, int code) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(cb_args);
  if (ctx->privateData) {
    fs_op_context* opCtx = reinterpret_cast<fs_op_context*>(ctx->privateData);
    g_fastfs->freeFsOp(opCtx);
  }
  ctx->errCode = code;
  if (ctx->errCode != 0) {
    SPDK_ERRLOG("unlock failed: %d\n", code);
  }
  __sync_synchronize();
  ctx->seqNo++;
}

static void fastfs_unlock(void* arg) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(arg);
  FastInode* inode = g_fastfs->status(ctx->path);
  if (!inode) { // don't own the lock
    return unlock_complete(ctx, -1);
  }
  fs_op_context* opCtx = g_fastfs->allocFsOp();
  ctx->privateData = opCtx;
  DeleteContext* delCtx = new (opCtx->private_data) DeleteContext();
  delCtx->parentId = inode->parentId_;
  delCtx->name = inode->name_;
  opCtx->callback = unlock_complete;
  opCtx->cb_args = ctx;
  g_fastfs->remove(*opCtx);
}

static void rename_complete(void* cb_args, int code) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(cb_args);
  if (ctx->privateData) {
    fs_op_context* opCtx = reinterpret_cast<fs_op_context*>(ctx->privateData);
    g_fastfs->freeFsOp(opCtx);
  }
  ctx->errCode = code;
  if (ctx->errCode != 0) {
    SPDK_ERRLOG("rename failed: %d\n", code);
  }
  __sync_synchronize();
  ctx->seqNo++;
}

static void fastfs_rename(void* arg) {
  ThreadCtx* ctx = reinterpret_cast<ThreadCtx*>(arg);
  FastInode* src = g_fastfs->status(ctx->path);
  if (!src) {
    ctx->privateData = nullptr;
    rename_complete(ctx, -1); // source file not exist
  } else {
    char* targetPath = reinterpret_cast<char*>(ctx->privateData);
    FastInode* target = g_fastfs->status(targetPath);
    std::string_view targetName;
    uint32_t newdir;
    if (!target) {
      std::string_view path(targetPath);
      size_t last_slash = path.find_last_of("/") + 1;
      std::string parent = std::string(path.substr(0, last_slash));
      target = g_fastfs->status(parent);
      if (!target) { // parent not exist
        ctx->privateData = nullptr;
        return rename_complete(ctx, -2);
      }
      targetName = std::string_view(
          path.data() + last_slash, path.size() - last_slash);
      newdir = target->ino_;
    } else {
      targetName = target->name_;
      newdir = target->parentId_;
    }
    fs_op_context* opCtx = g_fastfs->allocFsOp();
    ctx->privateData = opCtx;
    RenameContext* renameCtx = new (opCtx->private_data) RenameContext();
    renameCtx->olddir = src->parentId_;
    renameCtx->oldname = src->name_;
    renameCtx->newdir = newdir;
    renameCtx->newname = targetName;
    opCtx->callback = rename_complete;
    opCtx->cb_args = ctx;
    g_fastfs->rename(*opCtx);
  }
}

class FastFileSystem : public FileSystem {
public:
  FastFileSystem() {}
  ~FastFileSystem() override = default;

  static const char* kClassName() { return "FastFileSystem"; }
  static const char* kNickName() { return "fastfs"; }

  const char* Name() const override { return kClassName(); }
  const char* NickName() const override { return kNickName(); }

  bool IsInstanceOf(const std::string& name) const override {
    if (name == kNickName()) {
      return true;
    } else {
      return FileSystem::IsInstanceOf(name);
    }
  }

  IOStatus NewSequentialFile(const std::string& path, const FileOptions&,
      std::unique_ptr<FSSequentialFile>* result, IODebugContext*) override {
    FastSequentialFile* targetFile = new FastSequentialFile(path);
    spdk_thread_send_msg(g_app_thread, fastfs_open_sequential, targetFile);
    while (targetFile->seqNo_ == 0);
    result->reset(targetFile);
    return targetFile->fd_ > 0 ? IOStatus::OK() : IOStatus::IOError();
  }

  IOStatus NewRandomAccessFile(const std::string& path, const FileOptions&,
      std::unique_ptr<FSRandomAccessFile>* result, IODebugContext*) override {
    FastRandomAccessFile* targetFile = new FastRandomAccessFile(path);
    if (spdk_get_thread() == g_app_thread) {
      targetFile->fd_ = g_fastfs->open(path, O_RDONLY);
    } else {
      spdk_thread_send_msg(g_app_thread, fastfs_open_random, targetFile);
      while (targetFile->seqNo_ == 0);
    }
    result->reset(targetFile);
    return targetFile->fd_ > 0 ? IOStatus::OK() : IOStatus::IOError();
  }

  IOStatus NewWritableFile(const std::string& path, const FileOptions&,
      std::unique_ptr<FSWritableFile>* result, IODebugContext*) override {
    FastWritableFile* targetFile = new FastWritableFile(path);
    spdk_thread_send_msg(g_app_thread, fastfs_open_writable, targetFile);
    while (targetFile->seqNo_ == 0);
    result->reset(targetFile);
    return targetFile->fd_ > 0 ? IOStatus::OK() : IOStatus::IOError();
  }

  IOStatus NewDirectory(const std::string& path, const IOOptions&,
      std::unique_ptr<FSDirectory>* result, IODebugContext*) override {
    FastDirectory* targetDir = new FastDirectory(path);
    spdk_thread_send_msg(g_app_thread, fastfs_lookup_directory, targetDir);
    while (targetDir->seqNo_ == 0);
    result->reset(targetDir);
    return targetDir->inode_ != nullptr ? IOStatus::OK() : IOStatus::IOError();
  }

  IOStatus FileExists(const std::string& path,
      const IOOptions&, IODebugContext*) override {
    return fastfsOp(fastfs_lookup, path, nullptr);
  }

  IOStatus GetChildren(const std::string& dir, const IOOptions&,
      std::vector<std::string>* result, IODebugContext*) override {
    return fastfsOp(fastfs_readdir, dir, result);
  }

  IOStatus DeleteFile(const std::string& path,
      const IOOptions&, IODebugContext*) override {
    return fastfsOp(fastfs_delete, path, nullptr);
  }

  IOStatus Truncate(const std::string& path, size_t size,
      const IOOptions&, IODebugContext*) override {
    return fastfsOp(fastfs_truncate, path, &size);
  }

  IOStatus CreateDir(const std::string& path,
      const IOOptions&, IODebugContext*) override {
    return fastfsOp(fastfs_mkdir, path, &threadCtx.path);
  }

  IOStatus CreateDirIfMissing(const std::string& path,
      const IOOptions&, IODebugContext*) override {
    return fastfsOp(fastfs_mkdir, path, nullptr);
  }

  IOStatus DeleteDir(const std::string& path,
      const IOOptions&, IODebugContext*) override {
    return fastfsOp(fastfs_delete, path, nullptr);
  }

  IOStatus GetFileSize(const std::string& path, const IOOptions&,
      uint64_t* size, IODebugContext*) override {
    return fastfsOp(fastfs_getsize, path, size);
  }

  IOStatus IsDirectory(const std::string& path, const IOOptions&,
      bool* is_dir, IODebugContext*) override {
    return fastfsOp(fastfs_status, path, is_dir);
  }

  IOStatus RenameFile(const std::string& src, const std::string& target,
      const IOOptions&, IODebugContext*) override {
    return fastfsOp(fastfs_rename, src, const_cast<char*>(target.data()));
  }

  IOStatus LockFile(const std::string& path, const IOOptions&,
      FileLock** lock, IODebugContext*) override {
    return fastfsOp(fastfs_lock, path, lock);
  }

  IOStatus UnlockFile(FileLock* lock, const IOOptions&, IODebugContext*) override {
    FastFileLock* my_lock = static_cast<FastFileLock*>(lock);
    auto status = fastfsOp(fastfs_unlock, my_lock->path, nullptr);
    delete my_lock;
    return status;
  }

  IOStatus GetFileModificationTime(const std::string&,
      const IOOptions&, uint64_t*, IODebugContext*) override {
    return IOStatus::NotSupported(
        "GetFileModificationTime is not supported for FastFsEnv");
  }

  IOStatus GetTestDirectory(
      const IOOptions&, std::string* result, IODebugContext*) override {
    const char* env = getenv("TEST_TMPDIR");
    if (env && env[0] != '\0') {
      *result = env;
    } else {
      char buf[100];
      snprintf(buf, sizeof(buf), "/tmp/rocksdbtest-%d", int(geteuid()));
      *result = buf;
    }
    IOOptions opts;
    return CreateDirIfMissing(*result, opts, nullptr);
  }

  IOStatus GetAbsolutePath(const std::string& db_path, const IOOptions&,
      std::string* output_path, IODebugContext*) override {
    if (!db_path.empty() && db_path[0] == '/') {
      *output_path = db_path;
      return IOStatus::OK();
    } else {
      return IOStatus::IOError("db_path should start with '/'");
    }
  }

  void SupportedOps(int64_t& supported_ops) override {
    supported_ops = 0;
    supported_ops |= (1 << FSSupportedOps::kAsyncIO);
  }

private:
  template<typename Func, typename... Args>
  inline IOStatus fastfsOp(Func func, const std::string& path, void* privateData) {
    int seqNo = threadCtx.seqNo;
    threadCtx.path = path;
    threadCtx.privateData = privateData;
    spdk_thread_send_msg(g_app_thread, func, &threadCtx);
    while (threadCtx.seqNo == seqNo);
    switch (threadCtx.errCode) {
      case 0 : {
        return IOStatus::OK();
      }
      case 1 : {
        return IOStatus::NotFound();
      }
      default : {
        return IOStatus::IOError();
      }
    }
  }
};

#if USE_COROUTINES
static int fastfs_poll_funcs(void *arg) {
  SpdkExecutor* executor = reinterpret_cast<SpdkExecutor*>(arg);
  return executor->pollFuncs();
}

static void fastfs_exec_func(void* arg) {
  auto* wrapper = reinterpret_cast<FollyFuncWrapper*>(arg);
  wrapper->func();
  delete wrapper;
}

SpdkExecutor::SpdkExecutor() {
  poller = SPDK_POLLER_REGISTER(fastfs_poll_funcs, this, 0);
}

void SpdkExecutor::add(folly::Func func) {
  if (spdk_get_thread() == g_app_thread) {
    que.push(std::move(func));
  } else {
    auto* funcWrapper = new FollyFuncWrapper{std::move(func)};
    spdk_thread_send_msg(g_app_thread, fastfs_exec_func, funcWrapper);
  }
}
#endif  // USE_COROUTINES

class FastFSEnv : public CompositeEnvWrapper {
private:
  pthread_t reactor_;
  std::string conf_;

public:
  FastFSEnv(Env* base, std::shared_ptr<FileSystem> fs, const std::string& conf)
      : CompositeEnvWrapper(base, fs), conf_(conf) {
    struct spdk_app_opts* opts = new struct spdk_app_opts;
    spdk_app_opts_init(opts, sizeof(*opts));
    opts->name = "rocksdb";
    opts->rpc_addr = NULL;
    opts->hugepage_single_segments = 1;
    opts->json_config_file = conf_.c_str();
    opts->shutdown_cb = rocksdb_shutdown; // trigger by app_start_shutdown
    // opts->tpoint_group_mask = "0x80";
    pthread_create(&reactor_, NULL, &fastfs_init, opts);
    while (!g_fastfs_ready && !g_fastfs_start_failure);
  }

  virtual ~FastFSEnv() {
    spdk_app_start_shutdown();
    pthread_join(reactor_, NULL);
  }

  static const char* kClassName() { return "FastFSEnv"; }
  const char* Name() const override { return kClassName(); }

#if USE_COROUTINES
  folly::Executor* GetTaskExecutor() const override {
    return g_executor;
  }
#endif  // USE_COROUTINES
};

Env* NewFastFSEnv(
    Env* base, const std::string& conf, const std::string& bdev, bool format) {
  g_bdev = bdev;
  g_format = format;
  auto fs = std::make_shared<FastFileSystem>();
  FastFSEnv* env = new FastFSEnv(base, fs, conf);
  if (g_fastfs_start_failure) {
    delete env;
    return nullptr;
  } else {
    return env;
  }
}

} // namespace ROCKSDB_NAMESPACE
