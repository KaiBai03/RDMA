#pragma once

#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

// 一个最小可用的 C++11 线程池（支持可选的阻塞式有界队列）。
class ThreadPool
{
public:
    explicit ThreadPool(size_t nThreads, size_t maxQueueSize = 0)
    {
        max_queue_size_ = maxQueueSize;
        start(nThreads);
    }

    ThreadPool(const ThreadPool &) = delete;
    ThreadPool &operator=(const ThreadPool &) = delete;

    ~ThreadPool() { stop(); }

    void submit(std::function<void()> fn)
    {
        std::unique_lock<std::mutex> lk(m_);
        if (max_queue_size_ > 0)
        {
            cv_not_full_.wait(lk, [&]
                              { return stopping_ || q_.size() < max_queue_size_; });
        }
        if (stopping_)
            return;
        q_.push(std::move(fn));
        lk.unlock();
        cv_.notify_one();
    }

    void stop()
    {
        {
            std::lock_guard<std::mutex> lk(m_);
            if (stopping_)
                return;
            stopping_ = true;
        }
        cv_.notify_all();
        cv_not_full_.notify_all();
        for (auto &t : workers_)
        {
            if (t.joinable())
                t.join();
        }
        workers_.clear();
    }

private:
    void start(size_t nThreads)
    {
        if (nThreads == 0)
            nThreads = 1;
        workers_.reserve(nThreads);
        for (size_t i = 0; i < nThreads; ++i)
        {
            workers_.emplace_back([this]
                                  {
                while (true) {
                    std::function<void()> task;
                    {
                        std::unique_lock<std::mutex> lk(m_);
                        cv_.wait(lk, [&] { return stopping_ || !q_.empty(); });
                        if (stopping_ && q_.empty()) return;
                        task = std::move(q_.front());
                        q_.pop();
                        if (max_queue_size_ > 0) cv_not_full_.notify_one();
                    }
                    task();
                } });
        }
    }

private:
    std::mutex m_;
    std::condition_variable cv_;
    std::condition_variable cv_not_full_;
    std::queue<std::function<void()>> q_;
    std::vector<std::thread> workers_;
    bool stopping_ = false;
    size_t max_queue_size_ = 0;
};
