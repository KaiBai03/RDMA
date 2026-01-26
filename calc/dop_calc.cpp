#include "dop_calc.hpp"

#include <algorithm>
#include <cmath>
#include <vector>

static const double kPi = 3.14159265358979323846;
static double Deg2Rad(double deg) { return deg * (kPi / 180.0); }
static double Rad2Deg(double rad) { return rad * (180.0 / kPi); }

static const double kWgs84A = 6378137.0;
static const double kWgs84F = 1.0 / 298.257223563;
static const double kWgs84E2 = kWgs84F * (2.0 - kWgs84F);

static SPosECEF LlhToEcefWgs84(const SPosLLH &llh)
{
    const double lat = Deg2Rad(llh.Latitude);
    const double lon = Deg2Rad(llh.Longitude);
    const double h = llh.Heigh;

    const double sinLat = std::sin(lat);
    const double cosLat = std::cos(lat);
    const double sinLon = std::sin(lon);
    const double cosLon = std::cos(lon);

    const double N = kWgs84A / std::sqrt(1.0 - kWgs84E2 * sinLat * sinLat);

    SPosECEF e;
    e.xECEF = (N + h) * cosLat * cosLon;
    e.yECEF = (N + h) * cosLat * sinLon;
    e.zECEF = (N * (1.0 - kWgs84E2) + h) * sinLat;
    return e;
}

static double Dot3(const SPosECEF &a, const SPosECEF &b)
{
    return a.xECEF * b.xECEF + a.yECEF * b.yECEF + a.zECEF * b.zECEF;
}

static SPosECEF Sub3(const SPosECEF &a, const SPosECEF &b)
{
    SPosECEF o;
    o.xECEF = a.xECEF - b.xECEF;
    o.yECEF = a.yECEF - b.yECEF;
    o.zECEF = a.zECEF - b.zECEF;
    return o;
}

static double Norm3(const SPosECEF &v) { return std::sqrt(Dot3(v, v)); }

static void EcefToEnu(const SPosLLH &recvLlh, const SPosECEF &dEcef, double &e, double &n, double &u)
{
    const double lat = Deg2Rad(recvLlh.Latitude);
    const double lon = Deg2Rad(recvLlh.Longitude);

    const double sinLat = std::sin(lat);
    const double cosLat = std::cos(lat);
    const double sinLon = std::sin(lon);
    const double cosLon = std::cos(lon);

    e = -sinLon * dEcef.xECEF + cosLon * dEcef.yECEF;
    n = -sinLat * cosLon * dEcef.xECEF - sinLat * sinLon * dEcef.yECEF + cosLat * dEcef.zECEF;
    u = cosLat * cosLon * dEcef.xECEF + cosLat * sinLon * dEcef.yECEF + sinLat * dEcef.zECEF;
}

static double ElevationDegFromEnu(double e, double n, double u)
{
    const double r = std::sqrt(e * e + n * n + u * u);
    if (r <= 0.0)
        return -90.0;
    const double elev = std::asin(u / r);
    return Rad2Deg(elev);
}

static bool Invert4x4(const double A[4][4], double invA[4][4])
{
    double m[4][8];
    for (int i = 0; i < 4; ++i)
    {
        for (int j = 0; j < 4; ++j)
            m[i][j] = A[i][j];
        for (int j = 0; j < 4; ++j)
            m[i][j + 4] = (i == j) ? 1.0 : 0.0;
    }

    for (int col = 0; col < 4; ++col)
    {
        int pivot = col;
        double maxAbs = std::fabs(m[pivot][col]);
        for (int r = col + 1; r < 4; ++r)
        {
            double v = std::fabs(m[r][col]);
            if (v > maxAbs)
            {
                maxAbs = v;
                pivot = r;
            }
        }
        if (maxAbs < 1e-18)
            return false;
        if (pivot != col)
        {
            for (int c = 0; c < 8; ++c)
                std::swap(m[pivot][c], m[col][c]);
        }

        const double diag = m[col][col];
        for (int c = 0; c < 8; ++c)
            m[col][c] /= diag;

        for (int r = 0; r < 4; ++r)
        {
            if (r == col)
                continue;
            const double f = m[r][col];
            if (std::fabs(f) < 1e-30)
                continue;
            for (int c = 0; c < 8; ++c)
                m[r][c] -= f * m[col][c];
        }
    }

    for (int i = 0; i < 4; ++i)
        for (int j = 0; j < 4; ++j)
            invA[i][j] = m[i][j + 4];
    return true;
}

struct LosRow
{
    double a[4];
    double weight;
};

static bool BuildNormalMatrix(const std::vector<LosRow> &rows, double N[4][4])
{
    if (rows.size() < 4)
        return false;
    for (int i = 0; i < 4; ++i)
        for (int j = 0; j < 4; ++j)
            N[i][j] = 0.0;

    for (size_t k = 0; k < rows.size(); ++k)
    {
        const double w = rows[k].weight;
        const double *a = rows[k].a;
        for (int i = 0; i < 4; ++i)
            for (int j = 0; j < 4; ++j)
                N[i][j] += w * a[i] * a[j];
    }
    return true;
}

CalcResult CalcDopAtPos(const SPosLLH &posLLH,
                        const SSatInfoParamMap &SatInfo,
                        const SRecvParam &RecvParam,
                        const SJamParamMap &JamParam,
                        const SEnvironParam &EnvironParam)
{
    (void)JamParam;
    (void)EnvironParam;

    CalcResult out;
    out.VisDopValue = 99.0;
    out.AccessNum = 0;
    out.AvaDopValue = 99.0;
    out.AvailNum = 0;
    out.PosAccuracy = 0.0;
    out.AvailValue = 0;

    const double minElev = RecvParam.MinElevation;
    const SPosECEF recvEcef = LlhToEcefWgs84(posLLH);

    std::vector<LosRow> rows;
    rows.reserve(SatInfo.size());

    for (SSatInfoParamMap::const_iterator it = SatInfo.begin(); it != SatInfo.end(); ++it)
    {
        const SSatParam &sat = it->second;
        if (sat.SatCloce)
            continue;

        const SPosECEF d = Sub3(sat.PosEcef, recvEcef);
        const double r = Norm3(d);
        if (r <= 0.0)
            continue;

        double e = 0.0, n = 0.0, u = 0.0;
        EcefToEnu(posLLH, d, e, n, u);
        const double elevDeg = ElevationDegFromEnu(e, n, u);
        if (elevDeg < minElev)
            continue;

        const double ux = d.xECEF / r;
        const double uy = d.yECEF / r;
        const double uz = d.zECEF / r;

        LosRow row;
        row.a[0] = -ux;
        row.a[1] = -uy;
        row.a[2] = -uz;
        row.a[3] = 1.0;

        const double sinEl = std::sin(Deg2Rad(std::max(0.0, std::min(90.0, elevDeg))));
        row.weight = std::max(1e-6, sinEl * sinEl);
        rows.push_back(row);
    }

    out.AccessNum = static_cast<int>(rows.size());
    out.AvailNum = out.AccessNum;

    if (out.AccessNum >= 4)
    {
        double N[4][4];
        if (BuildNormalMatrix(rows, N))
        {
            double Q[4][4];
            if (Invert4x4(N, Q))
            {
                const double pdop = std::sqrt(std::max(0.0, Q[0][0] + Q[1][1] + Q[2][2]));
                out.VisDopValue = pdop;
                out.AvaDopValue = pdop;
                const double dopTh = 10.0;
                out.AvailValue = (pdop > 0.0 && pdop < dopTh) ? 1 : 0;
                out.PosAccuracy = pdop;
            }
        }
    }

    return out;
}
