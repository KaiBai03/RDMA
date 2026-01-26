#ifndef RDMA_BUF_POOL_HPP
#define RDMA_BUF_POOL_HPP

#include <cstdint>
#include <vector>
#include <queue>
#include <mutex>
#include <atomic>
#include <condition_variable>
#include <infiniband/verbs.h>

// 简单的 buffer 上下文，既用于 recv 也可用于 send
struct BufCtx
{
    uint64_t id;  // 唯一 id
    char *addr;   // buffer 内存起始地址
    uint32_t len; // buffer 长度
};

class RdmaBufPool
{
public:
    RdmaBufPool();
    ~RdmaBufPool();

    // 使用 pd 创建一个新的 pool：会分配一块连续内存并注册为 MR
    // 返回 0 表示成功
    int init(ibv_pd *pd, uint32_t buf_size, uint32_t count, int prot_flags = IBV_ACCESS_LOCAL_WRITE);

    // 非阻塞：返回 nullptr 表示无可用 buffer
    BufCtx *alloc();

    // 阻塞版本：timeout_ms == 0 表示无限等待；超时返回 nullptr
    BufCtx *alloc_blocking(uint32_t timeout_ms);

    // 将 ctx 归还到池里
    void free(BufCtx *ctx);

    // 释放资源
    void destroy();

    // 访问底层 MR（若需要）
    ibv_mr *mr() const { return mr_; }

    uint32_t buf_size() const { return buf_size_; }
    uint32_t count() const { return count_; }

    // 当前可用的 buffer 数（非原子精确值，仅供监控/决策）
    size_t available_count() const;

private:
    ibv_pd *pd_ = nullptr;
    ibv_mr *mr_ = nullptr;
    void *mem_ = nullptr;
    uint32_t buf_size_ = 0;
    uint32_t count_ = 0;
    std::vector<BufCtx> ctxs_;
    std::queue<BufCtx *> free_q_;
    mutable std::mutex mu_;
    std::condition_variable cv_;
    std::atomic<uint64_t> next_id_;
};

#endif // RDMA_BUF_POOL_HPP