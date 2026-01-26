#ifndef COMMON_HPP
#define COMMON_HPP

#include <iostream>
#include <vector>
#include <thread>
#include <chrono>
#include <rdma/rdma_verbs.h>
#include <rdma/rdma_cma.h>
#include <cstring>
#include <netinet/in.h>
#include <arpa/inet.h>

#define CQE 8192
#define MAX_SEND_WR 8192

// Buffer / pool defaults (可调整)
#define PRE_POST_RECV 8 // 初始预投递的 recv 数量
#define BUF_SIZE 15000  // 每个 buffer 大小（bytes）
#define SEND_POOL_SZ 8  // 发送缓冲池大小
#define SIG_MOD 32      // 每 SIG_MOD 次 send 打一次 signal

// 默认配置 - 可以在运行时通过命令行参数覆盖
#define DEFAULT_PORT 65533
#define DEFAULT_SERVER_IP "10.0.0.53"
#define DEFAULT_CLIENT_IP "10.0.0.55"

using namespace std;

struct RDMA
{
    rdma_event_channel *ec = nullptr;
    rdma_cm_id *listen_id = nullptr;
    rdma_cm_id *id = nullptr;
    ibv_pd *pd = nullptr;
    // legacy single MR (保留以兼容旧路径)
    ibv_mr *mr = nullptr;
    // 更多 MR（如果需要单独 send/recv MR 可在 pool 中创建）
    ibv_cq *cq = nullptr;
    ibv_qp *qp = nullptr;
    uint32_t rkey_on_remote = 0;
    uint64_t raddr_on_remote = 0;
    uint64_t wr_id = 0;
};

struct exchange_data
{
    uint32_t rkey;
    uint64_t raddr;
};

#endif // COMMON_HPP