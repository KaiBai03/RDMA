
#include "produce_tu/generate_job.hpp"

#include <atomic>
#include <random>

namespace produce_tu
{

    job_q generate_random_job_q(std::size_t job_count, std::size_t points_per_job)
    {
        job_q out;
        if (job_count == 0 || points_per_job == 0)
        {
            return out;
        }

        std::random_device rd;
        std::mt19937 rng(rd());

        static std::atomic<std::size_t> gid{1};

        std::uniform_real_distribution<double> lat(-90.0, 90.0);
        std::uniform_real_distribution<double> lon(-180.0, 180.0);
        std::uniform_real_distribution<double> hgt(0.0, 5000.0);

        std::uniform_real_distribution<double> ecef(-2.7e7, 2.7e7);
        std::uniform_int_distribution<int> prnDist(1, 60);
        std::uniform_int_distribution<int> satCntDist(6, 12);
        std::uniform_int_distribution<int> jamCntDist(1, 3);

        std::uniform_real_distribution<double> gainDist(0.0, 10.0);
        std::uniform_real_distribution<double> powerDist(10.0, 60.0);

        for (std::size_t j = 0; j < job_count; ++j)
        {
            job_item item;

            const std::size_t job_id = gid.fetch_add(1);
            item.param.job_id = job_id;

            // 1) recvsPos
            item.recvsPos.resize(points_per_job);
            for (std::size_t i = 0; i < points_per_job; ++i)
            {
                SPosLLH p;
                p.Latitude = lat(rng);
                p.Longitude = lon(rng);
                p.Heigh = hgt(rng);
                item.recvsPos[i] = p;
            }

            // 2) SatInfo
            const int satN = satCntDist(rng);
            for (int s = 0; s < satN; ++s)
            {
                SSatParam sp;
                sp.PRN = prnDist(rng);
                sp.FixGain = gainDist(rng);
                sp.SatPower = powerDist(rng);
                sp.IsPowerEnhence = (sp.PRN % 2 == 0);
                sp.EnhencePowerValue = sp.IsPowerEnhence ? 3.0 : 0.0;

                sp.PosEcef.xECEF = ecef(rng);
                sp.PosEcef.yECEF = ecef(rng);
                sp.PosEcef.zECEF = ecef(rng);

                sp.SatAntPara.AntennaType = sp.PRN % 3;

                const int fbN = 1 + (sp.PRN % 2);
                sp.FreBandMap.clear();
                for (int k = 0; k < fbN; ++k)
                {
                    FreqBand fb;
                    fb.Freq = 1268.52 * 1000000 + (k * 5.0 * 1000000);
                    fb.Band = 20.0 * 1000000;
                    fb.freqName = (k == 0 ? "BD-B3" : "GPS-L1");
                    sp.FreBandMap.push_back(fb);
                }

                const long satKey = static_cast<long>(1000 + sp.PRN);
                item.param.SatInfo[satKey] = sp;
            }

            // 3) RecvParam
            item.param.RecvParam = SRecvParam();
            item.param.RecvParam.RecvId = static_cast<long>(job_id);
            {
                FreqBand fb1;
                fb1.freqName = "BD-B3";
                FreqBand fb2;
                fb2.freqName = "GPS-L1";
                item.param.RecvParam.FreqMap["BD-B3"] = fb1;
                item.param.RecvParam.FreqMap["GPS-L1"] = fb2;
            }
            item.param.RecvParam.AntiJamCap.clear();
            item.param.RecvParam.AntiJamCap.push_back(10.0);
            item.param.RecvParam.AntiJamCap.push_back(8.0);
            item.param.RecvParam.AntiJamCap.push_back(6.0);

            item.param.RecvParam.FixGain = 3.0;
            item.param.RecvParam.RecievePower = -130;
            item.param.RecvParam.OperatePower = -30;
            item.param.RecvParam.TrackingThreshold = 25;
            item.param.RecvParam.RecieverNoise = 0;
            item.param.RecvParam.MinElevation = 5.0;
            item.param.RecvParam.RecvAntParam.AntennaType = 1;

            // 4) JamParam
            const int jamN = jamCntDist(rng);
            for (int t = 0; t < jamN; ++t)
            {
                SJamParam jp;
                jp.JamLLH.Latitude = lat(rng);
                jp.JamLLH.Longitude = lon(rng);
                jp.JamLLH.Heigh = 0.0;
                const long jamKey = static_cast<long>(2000 + t);
                item.param.JamParam[jamKey] = jp;
            }

            // 5) EnvironParam
            item.param.EnvironParam = SEnvironParam();
            item.param.EnvironParam.TerrianFlag = (job_id % 2 == 0);
            item.param.EnvironParam.TerrianPath = item.param.EnvironParam.TerrianFlag ? "data/terrain.tif" : "";
            item.param.EnvironParam.EarthSurfaceFlag = false;
            item.param.EnvironParam.SatTerrianFlag = false;

            out.push(std::move(item));
        }

        return out;
    }

} // namespace produce_tu
