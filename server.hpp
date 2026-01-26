#ifndef SERVER_HPP
#define SERVER_HPP

#include "common.hpp"           // 你的全局类型 RDMA 等（保留）
#include "rdma_proto_utils.hpp" // 包含 message.pb.h 以及我们放置的本地结构定义
#include "rdma_buf_pool.hpp"    // 提供 BufCtx, RdmaBufPool 等
#include <rdma/rdma_cma.h>      // rdma_cm_id
#include <string>

// 全局 server RDMA 实例（定义在 server.cpp）
extern RDMA server;

// 监听端口 / accept / post_recv / send / receive / run_loop
// 监听：建议传入 RDMA 设备对应网卡的 IP（如 IPoIB / RoCE 网卡 IP）。
// ip == nullptr 或 "0.0.0.0" 表示 INADDR_ANY。
int listen_on_ip_port(const char *ip, int port);
// 兼容旧接口：等价于 listen_on_ip_port(nullptr, port)
int listen_on_port(int port);
int accept();

// 接收JOB_PARAM(TASK_REQUEST)和RESULT_UNIT
std::string receive();

// 发送TASK_UNIT
int server_send_taskunit(rdma_cm_id *id, const rdma_proto::TaskUnit &task);

// 服务器主循环（可在单独线程中运行）
void server_run_loop();

// 推入任务到 server 的本地队列
void push_task_to_server_queue_proto(const rdma_proto::TaskUnit &t);

// 从 server 的结果队列中尝试弹出一个 ResultUnit（非阻塞）
bool server_try_pop_result_unit(rdma_proto::ResultUnit &out);

// 结果队列长度（仅用于调试/测试）
std::size_t server_result_queue_size();

// 缓存 JobParam（job_id -> JobParam），用于在下发该 job 的 task 前先发送一次参数
void cache_jobparam_on_server(const rdma_proto::JobParam &jp);

// 发送JOB_PARAM
int server_send_jobparam(rdma_cm_id *id, const rdma_proto::JobParam &jp, bool force_signaled = false);

// demo helper: 主动发送 NO_TASK（JOB_PARAM 且 job_id==0）
int server_send_no_task();

// demo helper: 重置 demo 相关状态（用于重复运行）
void server_demo_reset_flags();

// 停止 server 内部循环（用于 graceful shutdown）
void server_request_stop();

void server_cleanup_rdma();

#endif // SERVER_HPP