#ifndef RDMA_PROTO_UTILS_HPP
#define RDMA_PROTO_UTILS_HPP

#include "rdma_buf_pool.hpp"
#include "rdma_utils.hpp"
#include "message.pb.h" // 由 protoc 生成的头文件；请确保 CMake 将生成目录加入 include 路径

#include <arpa/inet.h>
#include <memory>
#include <string>
#include <vector>
#include <map>
#include "calc/Algorithm.h"

/* ----------------------------
   Envelope 发送/解析 声明
   ---------------------------- */

// 发送 Envelope：序列化 env 并使用 send_pool 的缓冲提交 ibv_send。
// 成功返回 0，非零表示出错。
// 该实现支持阻塞分配、周期性 signaled 发送以及 pending 队列。
int send_envelope(ibv_qp *qp, RdmaBufPool &send_pool, const rdma_proto::Envelope &env, bool force_signaled = false);

// 从接收缓冲解析 Envelope（4 字节长度前缀 + payload）。成功返回 true。
bool parse_envelope_from_buf(BufCtx *b, uint32_t byte_len, rdma_proto::Envelope &out_env);

/* ----------------------------
   转换器 声明（proto <-> 本地类型）
   ---------------------------- */

// TaskUnit 转换器
rdma_proto::TaskUnit taskunit_to_proto(const task_unit &t);
task_unit proto_to_taskunit(const rdma_proto::TaskUnit &p);

// ResultUnit 转换器
rdma_proto::ResultUnit resultunit_to_proto(const result_unit &r);
result_unit proto_to_resultunit(const rdma_proto::ResultUnit &p);

// JobParam 转换器
rdma_proto::JobParam jobparam_to_proto(const job_param &j);
job_param proto_to_jobparam(const rdma_proto::JobParam &p);

/* ----------------------------
   发送完成与清理的辅助函数
   - rdma_handle_send_completion : 在收到 WC_SEND（带 wr_id）时调用
   - rdma_drain_pending_send    : 在关闭时清空 pending 队列并回收缓冲
   ---------------------------- */
void rdma_handle_send_completion(BufCtx *completed, RdmaBufPool &send_pool);
void rdma_drain_pending_send(RdmaBufPool &send_pool);

#endif // RDMA_PROTO_UTILS_HPP