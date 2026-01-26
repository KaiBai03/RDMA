// Algorithm.h
//
// 说明：
// - 这是统一的应用层数据结构头，供 calc（计算模块）和 rdma_proto_utils（proto ↔ 本地类型转换）
// - 包含本地 job_param / task_unit / result_unit 的定义，供系统其他模块使用。

#ifndef ALGORITHM_H
#define ALGORITHM_H

#include <vector>
#include <map>
#include <string>
#include <cstdint>
#include <cstddef>

// Application types (规范定义)
// 注意：不要在头文件中使用 `using namespace std;`

typedef struct _SPosLLH
{
    double Latitude = 0.0;  // 单位是度
    double Longitude = 0.0; // 单位是度
    double Heigh = 0.0;
} SPosLLH; // 经纬高位置

typedef struct _SPosECEF
{
    double xECEF = 0.0;
    double yECEF = 0.0;
    double zECEF = 0.0;
} SPosECEF; // ECEF 坐标

// 频点带宽结构体
struct FreqBand
{
    double Freq = 1268.52 * 1000000;
    double Band = 20.0 * 1000000;
    std::string freqName = "BD-B3";
};

/* 天线参数 */
typedef struct _SAntennaParam
{
    int AntennaType = 0;
} SAntennaParam;

// 卫星发射参数
struct SSatParam
{
    int PRN = 0;
    std::vector<FreqBand> FreBandMap;
    double FixGain = 0;
    double SatPower = 0;
    bool IsPowerEnhence = false;
    double EnhencePowerValue = 0;
    double OrbitError = 0;
    double ClockError = 0;
    bool SatCloce = false;
    SPosECEF PosEcef;
    SAntennaParam SatAntPara;
    bool IsSat = true;
    int powerOnCount = 0;
    std::vector<unsigned long long> vecPowerOnStartTime;
    std::vector<unsigned long long> vecPowerOnEndTime;
};

typedef std::map<long, SSatParam> SSatInfoParamMap; // key 为卫星ID

typedef struct _SEqualCNRdefaultParam
{
    // 占位
} SEqualCNRdefaultParam;

struct IntegrateNavConfig
{
    // 占位
};

struct SIMUErrParam
{
    // 占位
};

// 接收机参数
struct SRecvParam
{
    long RecvId = 0;
    std::map<std::string, FreqBand> FreqMap;
    std::vector<double> AntiJamCap;
    double FixGain = 0;
    double RecievePower = -130;
    double OperatePower = -30;
    double TrackingThreshold = 25;
    double RecieverNoise = 0;
    double MinElevation = 0;
    SAntennaParam RecvAntParam;
    SEqualCNRdefaultParam EqualCNRdefaultParam;
    double Track_Calc_Step = -1.0;
    bool UseIntegrateNav = false;
    int EvalType = -1;
    IntegrateNavConfig IntegratedNavConf;
    SIMUErrParam LooseInteConf;
};

typedef struct _SJamParam
{
    SPosLLH JamLLH;
} SJamParam;

typedef std::map<long, SJamParam> SJamParamMap;

typedef struct _SEnvironParam
{
    std::string TerrianPath = "";
    bool TerrianFlag = false;
    bool EarthSurfaceFlag = false;
    bool SatTerrianFlag = false;
    bool CarrPostureFlag = false;
    bool CarrOutwardFlag = false;
    bool ElectroFlag = false;
    bool SpaceFlag = false;
    int ExternalAttitude = 0;
} SEnvironParam;

struct CalcResult
{
    double VisDopValue = 0;
    int AccessNum = 0;
    double AvaDopValue = 0;
    int AvailNum = 0;
    double PosAccuracy = 0;
    int AvailValue = 0;
    std::map<std::string, std::vector<double>> FinalSigrate;
};

/* ----------------------------
   本地容器类型（供各模块共享）
   ---------------------------- */

// 本地 JobParam 表示
struct job_param
{
    std::size_t job_id = 0;
    SSatInfoParamMap SatInfo;
    SRecvParam RecvParam;
    SJamParamMap JamParam;
    SEnvironParam EnvironParam;
};

// 本地 TaskUnit
struct task_unit
{
    std::vector<SPosLLH> recvsPos_;
    std::size_t unit_id_ = 0;
    std::size_t job_id_ = 0;
    std::uint64_t start_index = 0;
    std::size_t unit_size = 0;
};

// 本地 ResultUnit
struct result_unit
{
    std::size_t job_id = 0;
    std::size_t unit_id = 0;
    std::uint64_t start_index = 0;
    std::vector<CalcResult> calcResult;
};

#endif // ALGORITHM_H