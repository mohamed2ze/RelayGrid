export interface SparkBucket {
  sec: number;
  delivered: number;
  retried: number;
}

interface ThroughputSparklineProps {
  buckets: SparkBucket[];
  nowSec: number;
  windowSeconds?: number;
}

export function ThroughputSparkline({
  buckets,
  nowSec,
  windowSeconds = 30,
}: ThroughputSparklineProps) {
  const bySec = new Map<number, SparkBucket>();
  for (const b of buckets) {
    bySec.set(b.sec, b);
  }

  const series: Array<{ sec: number; delivered: number; retried: number; total: number }> = [];
  let maxVal = 1;
  let totalDelivered = 0;
  let totalRetried = 0;

  for (let i = windowSeconds - 1; i >= 0; i--) {
    const sec = nowSec - i;
    const hit = bySec.get(sec);
    const delivered = hit?.delivered ?? 0;
    const retried = hit?.retried ?? 0;
    const total = delivered + retried;
    totalDelivered += delivered;
    totalRetried += retried;
    if (total > maxVal) maxVal = total;
    series.push({ sec, delivered, retried, total });
  }

  const width = 180;
  const height = 30;
  const padY = 2;
  const plotH = height - padY * 2;
  const step = width / windowSeconds;
  const barW = Math.max(2, step - 2);
  const hasData = totalDelivered + totalRetried > 0;

  return (
    <div className="spark-wrap" aria-label={`30-second delivery throughput: ${totalDelivered} delivered, ${totalRetried} retried or DLQ`}>
      <svg
        className="spark-svg"
        width={width}
        height={height}
        viewBox={`0 0 ${width} ${height}`}
        role="img"
        aria-hidden="true"
      >
        <line
          x1={0}
          y1={height - padY}
          x2={width}
          y2={height - padY}
          className="spark-baseline"
        />
        {series.map((pt, idx) => {
          if (pt.total === 0) return null;
          const x = idx * step + 1;
          const okH = (pt.delivered / maxVal) * plotH;
          const errH = (pt.retried / maxVal) * plotH;
          const okY = height - padY - okH;
          const errY = okY - errH;
          return (
            <g key={pt.sec}>
              {pt.delivered > 0 && (
                <rect
                  x={x}
                  y={okY}
                  width={barW}
                  height={Math.max(2, okH)}
                  rx={0.5}
                  className="spark-bar-ok"
                />
              )}
              {pt.retried > 0 && (
                <rect
                  x={x}
                  y={errY}
                  width={barW}
                  height={Math.max(2, errH)}
                  rx={0.5}
                  className="spark-bar-err"
                />
              )}
            </g>
          );
        })}
      </svg>
      <div className="spark-meta">
        <span className="spark-window">{windowSeconds}s live</span>
        <span className="spark-legend">
          <span className="spark-dot spark-dot-ok" aria-hidden="true" />
          <span className="tabular">{hasData ? totalDelivered : 0}</span>
          <span className="spark-dot spark-dot-err" aria-hidden="true" />
          <span className="tabular">{hasData ? totalRetried : 0}</span>
        </span>
      </div>
    </div>
  );
}
