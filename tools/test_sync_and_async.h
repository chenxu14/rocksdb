//  Copyright (c) Meta Platforms, Inc. and affiliates.
//
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "util/coro_utils.h"

#if defined(WITHOUT_COROUTINES) || \
    (defined(USE_COROUTINES) && defined(WITH_COROUTINES))

namespace ROCKSDB_NAMESPACE {

DEFINE_SYNC_AND_ASYNC(int, method9)() {
  CO_RETURN 10;
}

DEFINE_SYNC_AND_ASYNC(int, method8)() {
  int res = CO_AWAIT(method9)();
  CO_RETURN res;
}

DEFINE_SYNC_AND_ASYNC(int, method7)() {
  int res = CO_AWAIT(method8)();
  CO_RETURN res;
}

DEFINE_SYNC_AND_ASYNC(int, method6)() {
  int res = CO_AWAIT(method7)();
  CO_RETURN res;
}

DEFINE_SYNC_AND_ASYNC(int, method5)() {
  int res = CO_AWAIT(method6)();
  CO_RETURN res;
}

DEFINE_SYNC_AND_ASYNC(int, method4)() {
  int res = CO_AWAIT(method5)();
  CO_RETURN res;
}

DEFINE_SYNC_AND_ASYNC(int, method3)() {
  int res = CO_AWAIT(method4)();
  CO_RETURN res;
}

DEFINE_SYNC_AND_ASYNC(int, method2)() {
  int res = CO_AWAIT(method3)();
  CO_RETURN res;
}

DEFINE_SYNC_AND_ASYNC(int, method1)() {
  int res = CO_AWAIT(method2)();
  CO_RETURN res;
}

DEFINE_SYNC_AND_ASYNC(int, method0)() {
  int res = CO_AWAIT(method1)();
  CO_RETURN res;
}

}  // namespace ROCKSDB_NAMESPACE
#endif
