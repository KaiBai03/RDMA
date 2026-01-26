#include "rdma_proto_utils.hpp"
#include "message.pb.h"
#include "common.hpp"

#include <cstring>
#include <iostream>
#include <arpa/inet.h>
#include <infiniband/verbs.h>
#include <cstdint>
#include <deque>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <chrono>
#include <cassert>
#include <vector>

// ---------- 全局 pending send 队列 / 限流 控制 ----------

// pending 队列按发送顺序保存已提交但未回收的 send 缓冲
static std::mutex g_pending_mtx;
static std::deque<BufCtx *> g_pending_send_q;

// outstanding 计数（已提交但尚未归还的 send buffers）
static std::atomic<uint32_t> g_outstanding{0};
static std::mutex g_out_mtx;
static std::condition_variable g_out_cv;

// 发送序号用于周期性 signaled 决策
static std::atomic<uint64_t> g_send_seq{0};

// 周期性 signaled 的频率：使用 common.hpp 中的 SIG_MOD（若为0则采用默认 32）
static const uint32_t g_SIGNAL_EVERY = (SIG_MOD > 0 ? SIG_MOD : 32);

// 计算针对 pool 的最大 outstanding（保留若干 buffer 作安全边际）
static uint32_t max_outstanding_for_pool(const RdmaBufPool &pool)
{
    uint32_t cnt = static_cast<uint32_t>(pool.count());
    if (cnt <= 4)
        return cnt;
    return cnt - 4;
}

// ---------- send_envelope / parse_envelope_from_buf ----------

int send_envelope(ibv_qp *qp, RdmaBufPool &send_pool, const rdma_proto::Envelope &env, bool force_signaled)
{
    std::string payload;
    if (!env.SerializeToString(&payload))
    {
        std::cerr << "[send_envelope] SerializeToString failed\n";
        return -1;
    }

    uint32_t payload_len = static_cast<uint32_t>(payload.size());
    uint32_t total_len = payload_len + sizeof(uint32_t);
    if (total_len > send_pool.buf_size())
    {
        std::cerr << "[send_envelope] message too large: " << total_len << " > " << send_pool.buf_size() << "\n";
        return -1;
    }

    // Backpressure: 等待 outstanding 小于阈值
    uint32_t max_out = max_outstanding_for_pool(send_pool);
    {
        std::unique_lock<std::mutex> lk(g_out_mtx);
        g_out_cv.wait(lk, [&]
                      { return g_outstanding.load() < max_out; });
    }

    // 阻塞分配 send buffer（超时 500ms，可根据需求调整或改为 0 表示无限等待）
    BufCtx *sctx = send_pool.alloc_blocking(500);
    if (!sctx)
    {
        std::cerr << "[send_envelope] no send buffer available (alloc_blocking timed out)\n";
        return -1;
    }

    uint32_t net_len = htonl(payload_len);
    memcpy(sctx->addr, &net_len, sizeof(net_len));
    memcpy(sctx->addr + sizeof(net_len), payload.data(), payload_len);

    ibv_sge sge;
    memset(&sge, 0, sizeof(sge));
    sge.addr = reinterpret_cast<uintptr_t>(sctx->addr);
    sge.length = total_len;
    sge.lkey = send_pool.mr()->lkey;

    ibv_send_wr wr;
    memset(&wr, 0, sizeof(wr));
    wr.wr_id = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(sctx));
    wr.opcode = IBV_WR_SEND;
    wr.sg_list = &sge;
    wr.num_sge = 1;

    // 决定是否 signaled：强制 signaled 或每 g_SIGNAL_EVERY 次 signaled
    uint64_t seq = g_send_seq.fetch_add(1) + 1;
    bool is_signaled = force_signaled || ((seq % g_SIGNAL_EVERY) == 0);
    if (is_signaled)
        wr.send_flags = IBV_SEND_SIGNALED;

    ibv_send_wr *bad = nullptr;
    int ret = ibv_post_send(qp, &wr, &bad);
    if (ret)
    {
        std::cerr << "[send_envelope] ibv_post_send failed: " << ret << "\n";
        send_pool.free(sctx);
        return ret;
    }

    // 记录 pending（按发送顺序）
    {
        std::lock_guard<std::mutex> lk(g_pending_mtx);
        g_pending_send_q.push_back(sctx);
    }
    g_outstanding.fetch_add(1);

    return 0;
}

bool parse_envelope_from_buf(BufCtx *b, uint32_t byte_len, rdma_proto::Envelope &out_env)
{
    if (!b)
        return false;
    if (byte_len < sizeof(uint32_t))
    {
        std::cerr << "[parse_envelope_from_buf] short receive: " << byte_len << "\n";
        return false;
    }
    uint32_t net_len = 0;
    memcpy(&net_len, b->addr, sizeof(net_len));
    uint32_t payload_len = ntohl(net_len);
    if (payload_len + sizeof(net_len) > byte_len)
    {
        std::cerr << "[parse_envelope_from_buf] incomplete payload: got " << byte_len << " expected " << (payload_len + sizeof(net_len)) << "\n";
        return false;
    }
    if (!out_env.ParseFromArray(b->addr + sizeof(net_len), payload_len))
    {
        std::cerr << "[parse_envelope_from_buf] ParseFromArray failed\n";
        return false;
    }
    return true;
}

// ---------- helpers for conversions ----------

static rdma_proto::SPosLLH to_proto_SPosLLH(const SPosLLH &s)
{
    rdma_proto::SPosLLH p;
    p.set_latitude(s.Latitude);
    p.set_longitude(s.Longitude);
    p.set_heigh(s.Heigh);
    return p;
}

static SPosLLH from_proto_SPosLLH(const rdma_proto::SPosLLH &p)
{
    SPosLLH s;
    s.Latitude = p.latitude();
    s.Longitude = p.longitude();
    s.Heigh = p.heigh();
    return s;
}

static rdma_proto::CalcResult to_proto_CalcResult(const CalcResult &c)
{
    rdma_proto::CalcResult p;
    p.set_visdopvalue(c.VisDopValue);
    p.set_accessnum(static_cast<int32_t>(c.AccessNum));
    p.set_avadopvalue(c.AvaDopValue);
    p.set_availnum(static_cast<int32_t>(c.AvailNum));
    p.set_posaccuracy(c.PosAccuracy);
    p.set_availvalue(static_cast<int32_t>(c.AvailValue));
    for (const auto &kv : c.FinalSigrate)
    {
        rdma_proto::DoubleList dl;
        for (double v : kv.second)
            dl.add_values(v);
        (*p.mutable_finalsigrate())[kv.first] = dl;
    }
    return p;
}

static CalcResult from_proto_CalcResult(const rdma_proto::CalcResult &p)
{
    CalcResult c;
    c.VisDopValue = p.visdopvalue();
    c.AccessNum = p.accessnum();
    c.AvaDopValue = p.avadopvalue();
    c.AvailNum = p.availnum();
    c.PosAccuracy = p.posaccuracy();
    c.AvailValue = p.availvalue();
    for (const auto &kv : p.finalsigrate())
    {
        std::vector<double> vec;
        vec.reserve(kv.second.values_size());
        for (int i = 0; i < kv.second.values_size(); ++i)
            vec.push_back(kv.second.values(i));
        c.FinalSigrate.emplace(kv.first, std::move(vec));
    }
    return c;
}

// ---------- task_unit <-> rdma_proto::TaskUnit ----------

rdma_proto::TaskUnit taskunit_to_proto(const task_unit &t)
{
    rdma_proto::TaskUnit p;
    for (const auto &pos : t.recvsPos_)
    {
        rdma_proto::SPosLLH *pp = p.add_recvspos();
        pp->set_latitude(pos.Latitude);
        pp->set_longitude(pos.Longitude);
        pp->set_heigh(pos.Heigh);
    }
    p.set_unit_id(static_cast<uint64_t>(t.unit_id_));
    p.set_job_id(static_cast<uint64_t>(t.job_id_));
    p.set_start_index(static_cast<uint64_t>(t.start_index));
    p.set_unit_size(static_cast<uint64_t>(t.unit_size));
    return p;
}

task_unit proto_to_taskunit(const rdma_proto::TaskUnit &p)
{
    task_unit t;
    t.unit_id_ = static_cast<size_t>(p.unit_id());
    t.job_id_ = static_cast<size_t>(p.job_id());
    t.start_index = static_cast<uint64_t>(p.start_index());
    t.unit_size = static_cast<size_t>(p.unit_size());
    t.recvsPos_.clear();
    t.recvsPos_.reserve(p.recvspos_size());
    for (int i = 0; i < p.recvspos_size(); ++i)
    {
        t.recvsPos_.push_back(from_proto_SPosLLH(p.recvspos(i)));
    }
    return t;
}

// ---------- result_unit <-> rdma_proto::ResultUnit ----------

rdma_proto::ResultUnit resultunit_to_proto(const result_unit &r)
{
    rdma_proto::ResultUnit p;
    p.set_job_id(static_cast<uint64_t>(r.job_id));
    p.set_unit_id(static_cast<uint64_t>(r.unit_id));
    p.set_start_index(static_cast<uint64_t>(r.start_index));
    for (const auto &cr : r.calcResult)
    {
        rdma_proto::CalcResult *pc = p.add_calcresult();
        pc->set_visdopvalue(cr.VisDopValue);
        pc->set_accessnum(static_cast<int32_t>(cr.AccessNum));
        pc->set_avadopvalue(cr.AvaDopValue);
        pc->set_availnum(static_cast<int32_t>(cr.AvailNum));
        pc->set_posaccuracy(cr.PosAccuracy);
        pc->set_availvalue(static_cast<int32_t>(cr.AvailValue));
        for (const auto &kv : cr.FinalSigrate)
        {
            rdma_proto::DoubleList dl;
            for (double v : kv.second)
                dl.add_values(v);
            (*pc->mutable_finalsigrate())[kv.first] = dl;
        }
    }
    return p;
}

result_unit proto_to_resultunit(const rdma_proto::ResultUnit &p)
{
    result_unit r;
    r.job_id = static_cast<size_t>(p.job_id());
    r.unit_id = static_cast<size_t>(p.unit_id());
    r.start_index = static_cast<uint64_t>(p.start_index());
    r.calcResult.clear();
    r.calcResult.reserve(p.calcresult_size());
    for (int i = 0; i < p.calcresult_size(); ++i)
    {
        r.calcResult.push_back(from_proto_CalcResult(p.calcresult(i)));
    }
    return r;
}

// ---------- job_param <-> rdma_proto::JobParam ----------

rdma_proto::JobParam jobparam_to_proto(const job_param &j)
{
    rdma_proto::JobParam p;
    p.set_job_id(static_cast<uint64_t>(j.job_id));

    for (const auto &kv : j.SatInfo)
    {
        rdma_proto::SSatParam sp;
        sp.set_prn(kv.second.PRN);
        sp.set_fixgain(kv.second.FixGain);
        sp.set_satpower(kv.second.SatPower);
        sp.set_ispowerenhence(kv.second.IsPowerEnhence);
        sp.set_enhencepowervalue(kv.second.EnhencePowerValue);
        sp.set_orbiterror(kv.second.OrbitError);
        sp.set_clockerror(kv.second.ClockError);
        sp.set_satcloce(kv.second.SatCloce);

        rdma_proto::SPosECEF pe;
        pe.set_xecef(kv.second.PosEcef.xECEF);
        pe.set_yecef(kv.second.PosEcef.yECEF);
        pe.set_zecef(kv.second.PosEcef.zECEF);
        *sp.mutable_posecef() = pe;

        rdma_proto::SAntennaParam ap;
        ap.set_antennatype(kv.second.SatAntPara.AntennaType);
        *sp.mutable_satantpara() = ap;

        sp.set_issat(kv.second.IsSat);
        sp.set_poweroncount(static_cast<int32_t>(kv.second.powerOnCount));
        for (auto v : kv.second.vecPowerOnStartTime)
            sp.add_vecpoweronstarttime(static_cast<uint64_t>(v));
        for (auto v : kv.second.vecPowerOnEndTime)
            sp.add_vecpoweronendtime(static_cast<uint64_t>(v));

        for (const auto &fb : kv.second.FreBandMap)
        {
            rdma_proto::FreqBand *fbb = sp.add_frebandmap();
            fbb->set_freq(fb.Freq);
            fbb->set_band(fb.Band);
            fbb->set_freqname(fb.freqName);
        }

        (*p.mutable_satinfo())[static_cast<int64_t>(kv.first)] = sp;
    }

    rdma_proto::SRecvParam rp;
    rp.set_recvid(static_cast<int64_t>(j.RecvParam.RecvId));
    for (const auto &fm : j.RecvParam.FreqMap)
    {
        rdma_proto::FreqBand fb;
        fb.set_freq(fm.second.Freq);
        fb.set_band(fm.second.Band);
        fb.set_freqname(fm.second.freqName);
        (*rp.mutable_freqmap())[fm.first] = fb;
    }
    for (double v : j.RecvParam.AntiJamCap)
        rp.add_antijamcap(v);
    rp.set_fixgain(j.RecvParam.FixGain);
    rp.set_recievepower(j.RecvParam.RecievePower);
    rp.set_operatepower(j.RecvParam.OperatePower);
    rp.set_trackingthreshold(j.RecvParam.TrackingThreshold);
    rp.set_recievernoise(j.RecvParam.RecieverNoise);
    rp.set_minelevation(j.RecvParam.MinElevation);
    rdma_proto::SAntennaParam recv_ap;
    recv_ap.set_antennatype(j.RecvParam.RecvAntParam.AntennaType);
    *rp.mutable_recvantparam() = recv_ap;
    rp.set_track_calc_step(j.RecvParam.Track_Calc_Step);
    rp.set_useintegratenav(j.RecvParam.UseIntegrateNav);
    rp.set_evaltype(j.RecvParam.EvalType);
    *p.mutable_recvparam() = rp;

    for (const auto &kv : j.JamParam)
    {
        rdma_proto::SJamParam jam;
        *jam.mutable_jamllh() = to_proto_SPosLLH(kv.second.JamLLH);
        (*p.mutable_jamparam())[static_cast<int64_t>(kv.first)] = jam;
    }

    rdma_proto::SEnvironParam ep;
    ep.set_terrianpath(j.EnvironParam.TerrianPath);
    ep.set_terrianflag(j.EnvironParam.TerrianFlag);
    ep.set_earthsurfaceflag(j.EnvironParam.EarthSurfaceFlag);
    ep.set_satterrianflag(j.EnvironParam.SatTerrianFlag);
    ep.set_carrpostureflag(j.EnvironParam.CarrPostureFlag);
    ep.set_carroutwardflag(j.EnvironParam.CarrOutwardFlag);
    ep.set_electroflag(j.EnvironParam.ElectroFlag);
    ep.set_spaceflag(j.EnvironParam.SpaceFlag);
    ep.set_externalattitude(j.EnvironParam.ExternalAttitude);
    *p.mutable_environparam() = ep;

    return p;
}

job_param proto_to_jobparam(const rdma_proto::JobParam &p)
{
    job_param j;
    j.job_id = static_cast<size_t>(p.job_id());

    for (const auto &kv : p.satinfo())
    {
        SSatParam sp;
        sp.PRN = kv.second.prn();
        sp.FixGain = kv.second.fixgain();
        sp.SatPower = kv.second.satpower();
        sp.IsPowerEnhence = kv.second.ispowerenhence();
        sp.EnhencePowerValue = kv.second.enhencepowervalue();
        sp.OrbitError = kv.second.orbiterror();
        sp.ClockError = kv.second.clockerror();
        sp.SatCloce = kv.second.satcloce();
        if (kv.second.has_posecef())
        {
            sp.PosEcef.xECEF = kv.second.posecef().xecef();
            sp.PosEcef.yECEF = kv.second.posecef().yecef();
            sp.PosEcef.zECEF = kv.second.posecef().zecef();
        }
        if (kv.second.has_satantpara())
        {
            sp.SatAntPara.AntennaType = kv.second.satantpara().antennatype();
        }
        sp.IsSat = kv.second.issat();
        sp.powerOnCount = kv.second.poweroncount();
        for (int i = 0; i < kv.second.vecpoweronstarttime_size(); ++i)
            sp.vecPowerOnStartTime.push_back(kv.second.vecpoweronstarttime(i));
        for (int i = 0; i < kv.second.vecpoweronendtime_size(); ++i)
            sp.vecPowerOnEndTime.push_back(kv.second.vecpoweronendtime(i));
        for (int i = 0; i < kv.second.frebandmap_size(); ++i)
        {
            FreqBand fb;
            fb.Freq = kv.second.frebandmap(i).freq();
            fb.Band = kv.second.frebandmap(i).band();
            fb.freqName = kv.second.frebandmap(i).freqname();
            sp.FreBandMap.push_back(fb);
        }
        j.SatInfo.emplace(static_cast<long>(kv.first), std::move(sp));
    }

    if (p.has_recvparam())
    {
        const auto &rp = p.recvparam();
        j.RecvParam.RecvId = static_cast<long>(rp.recvid());
        for (const auto &fm : rp.freqmap())
        {
            FreqBand fb;
            fb.Freq = fm.second.freq();
            fb.Band = fm.second.band();
            fb.freqName = fm.second.freqname();
            j.RecvParam.FreqMap.emplace(fm.first, fb);
        }
        for (int i = 0; i < rp.antijamcap_size(); ++i)
            j.RecvParam.AntiJamCap.push_back(rp.antijamcap(i));
        j.RecvParam.FixGain = rp.fixgain();
        j.RecvParam.RecievePower = rp.recievepower();
        j.RecvParam.OperatePower = rp.operatepower();
        j.RecvParam.TrackingThreshold = rp.trackingthreshold();
        j.RecvParam.RecieverNoise = rp.recievernoise();
        j.RecvParam.MinElevation = rp.minelevation();
        if (rp.has_recvantparam())
            j.RecvParam.RecvAntParam.AntennaType = rp.recvantparam().antennatype();
        j.RecvParam.Track_Calc_Step = rp.track_calc_step();
        j.RecvParam.UseIntegrateNav = rp.useintegratenav();
        j.RecvParam.EvalType = rp.evaltype();
    }

    for (const auto &kv : p.jamparam())
    {
        SJamParam sp;
        if (kv.second.has_jamllh())
            sp.JamLLH = from_proto_SPosLLH(kv.second.jamllh());
        j.JamParam.emplace(static_cast<long>(kv.first), std::move(sp));
    }

    if (p.has_environparam())
    {
        const auto &ep = p.environparam();
        j.EnvironParam.TerrianPath = ep.terrianpath();
        j.EnvironParam.TerrianFlag = ep.terrianflag();
        j.EnvironParam.EarthSurfaceFlag = ep.earthsurfaceflag();
        j.EnvironParam.SatTerrianFlag = ep.satterrianflag();
        j.EnvironParam.CarrPostureFlag = ep.carrpostureflag();
        j.EnvironParam.CarrOutwardFlag = ep.carroutwardflag();
        j.EnvironParam.ElectroFlag = ep.electroflag();
        j.EnvironParam.SpaceFlag = ep.spaceflag();
        j.EnvironParam.ExternalAttitude = ep.externalattitude();
    }

    return j;
}

// ---------- send-completion handler & drain ----------

void rdma_handle_send_completion(BufCtx *completed, RdmaBufPool &send_pool)
{
    if (!completed)
        return;
    std::lock_guard<std::mutex> lk(g_pending_mtx);
    // 从队列头依序弹出并 free，直到释放到 completed（包含）
    while (!g_pending_send_q.empty())
    {
        BufCtx *head = g_pending_send_q.front();
        g_pending_send_q.pop_front();
        send_pool.free(head);
        g_outstanding.fetch_sub(1);
        if (head == completed)
            break;
    }
    // 通知等待者
    g_out_cv.notify_one();
}

void rdma_drain_pending_send(RdmaBufPool &send_pool)
{
    std::lock_guard<std::mutex> lk(g_pending_mtx);
    while (!g_pending_send_q.empty())
    {
        BufCtx *b = g_pending_send_q.front();
        g_pending_send_q.pop_front();
        send_pool.free(b);
    }
    g_outstanding.store(0);
    g_out_cv.notify_all();
}