#include "rdma_buf_pool.hpp"
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <chrono>
#include <unistd.h>

RdmaBufPool::RdmaBufPool() : pd_(nullptr), mr_(nullptr), mem_(nullptr), buf_size_(0), count_(0), next_id_(1) {}

RdmaBufPool::~RdmaBufPool() { destroy(); }

int RdmaBufPool::init(ibv_pd *pd, uint32_t buf_size, uint32_t count, int prot_flags)
{
    if (!pd || buf_size == 0 || count == 0)
        return -1;
    pd_ = pd;
    buf_size_ = buf_size;
    count_ = count;

    size_t total = (size_t)buf_size_ * count_;
    // 使用页对齐内存，避免部分 provider 在 reg_mr 路径上踩雷
    const long page_sz = sysconf(_SC_PAGESIZE);
    const size_t align = (page_sz > 0) ? static_cast<size_t>(page_sz) : 4096u;
    void *p = nullptr;
    int perr = posix_memalign(&p, align, total);
    if (perr != 0 || !p)
    {
        std::cerr << "[RdmaBufPool] posix_memalign failed err=" << perr << " align=" << align << " total=" << total << std::endl;
        return -1;
    }
    mem_ = p;
    memset(mem_, 0, total);

    mr_ = ibv_reg_mr(pd_, mem_, total, prot_flags);
    if (!mr_)
    {
        std::cerr << "[RdmaBufPool] ibv_reg_mr failed" << std::endl;
        std::free(mem_);
        mem_ = nullptr;
        return -1;
    }

    ctxs_.resize(count_);
    for (uint32_t i = 0; i < count_; ++i)
    {
        ctxs_[i].id = next_id_.fetch_add(1);
        ctxs_[i].addr = static_cast<char *>(mem_) + (size_t)i * buf_size_;
        ctxs_[i].len = buf_size_;
        free_q_.push(&ctxs_[i]);
    }

    return 0;
}

BufCtx *RdmaBufPool::alloc()
{
    std::lock_guard<std::mutex> lk(mu_);
    if (free_q_.empty())
        return nullptr;
    BufCtx *b = free_q_.front();
    free_q_.pop();
    return b;
}

BufCtx *RdmaBufPool::alloc_blocking(uint32_t timeout_ms)
{
    std::unique_lock<std::mutex> lk(mu_);
    if (timeout_ms == 0)
    {
        cv_.wait(lk, [&]
                 { return !free_q_.empty(); });
    }
    else
    {
        if (!cv_.wait_for(lk, std::chrono::milliseconds(timeout_ms), [&]
                          { return !free_q_.empty(); }))
            return nullptr;
    }

    if (free_q_.empty())
        return nullptr;
    BufCtx *b = free_q_.front();
    free_q_.pop();
    return b;
}

void RdmaBufPool::free(BufCtx *ctx)
{
    if (!ctx)
        return;
    {
        std::lock_guard<std::mutex> lk(mu_);
        free_q_.push(ctx);
    }
    cv_.notify_one();
}

void RdmaBufPool::destroy()
{
    if (mr_)
    {
        ibv_dereg_mr(mr_);
        mr_ = nullptr;
    }
    if (mem_)
    {
        std::free(mem_);
        mem_ = nullptr;
    }
    // clear queue & ctxs_
    std::lock_guard<std::mutex> lk(mu_);
    while (!free_q_.empty())
        free_q_.pop();
    ctxs_.clear();
    buf_size_ = 0;
    count_ = 0;
}

size_t RdmaBufPool::available_count() const
{
    std::lock_guard<std::mutex> lk(mu_);
    return free_q_.size();
}