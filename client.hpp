#ifndef CLIENT_HPP
#define CLIENT_HPP

#include "common.hpp"
#include "rdma_buf_pool.hpp"
#include "rdma_proto_utils.hpp" // <- 包含 message.pb.h 及本地结构定义
#include <rdma/rdma_cma.h>
#include <string>

// 全局 client RDMA 实例（定义在 client.cpp）
extern RDMA client;

// connect / post_recv / send / receive / cleanup
int connect_to_ip_on_port(const char *ip, int port);
int client_post_recv();
int send(std::string message);

// 发送请求任务或其它控制消息（现在使用 protobuf JobParam）
// 返回 0 表示发送成功。
int client_send_task_request();

// 发送结果（ResultUnit）
int client_send_result_unit(const rdma_proto::ResultUnit &ru);

// 启动/停止线程
std::vector<std::thread> start_client_all_threads();
void client_request_stop();
void client_cleanup_rdma();

// demo helpers: 当收到 server 的 NO_TASK 响应（JOB_PARAM 且 job_id==0）时置位
bool client_demo_no_task_received();
void client_demo_reset_flags();

#endif // CLIENT_HPP