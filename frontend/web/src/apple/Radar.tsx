import {useEffect, useState} from 'react';
import {useOperation} from '../interaction/model';
import {go, href} from '../app/router';
import {amount, errorMessage, missing, number} from '../shared/format';
import {Card, DataTable, Empty, Lamp, Notice, PageHead, Tag} from './ui';
import type {Column} from './ui';

type LampLevel = 'ok' | 'warn' | 'error' | 'idle';

/** One row returned by an operation, enough for every criterion's columns. */
interface Row {
  date?: string;
  at?: string;
  code: string;
  name: string;
  amount: number | null;
  baseline: number | null;
  ratio: number | null;
  samples?: number;
  status?: string;
  active_count?: number;
  /** radar.intraday: share of the day's amount in one residual window. */
  residual_share?: number;
  /** The 5-minute turnover line behind the verdict, and the burst window. */
  series?: {at: string; amount: number; close: number | null}[];
  window?: [number, number];
}

interface Result {
  /** radar.intraday: the day actually screened. */
  date?: string;
  as_of: string | null;
  /** How far the data actually reaches — independent of any signal. */
  watermark: string | null;
  /** signal = found · clear = scanned with nothing · unavailable = not scanned. */
  state?: 'signal' | 'clear' | 'unavailable';
  items: Row[];
  available?: boolean;
  /** radar.intraday: cross-section breadth and the screen verdict. */
  signal?: boolean;
  burst_count?: number;
  scored_count?: number;
  min_breadth?: number;
  error?: string;
}

interface ReadLike {status: string; value?: Result; error?: string}

/**
 * National-team entry is one conclusion read through three variables. They
 * are evidence, not three independent radars: the card gives a single verdict
 * and each variable explains how much it supports that verdict. Each read has
 * its own target so one unloading effect cannot reset another's slot.
 */
type VarId = 'flow' | 'intraday' | 'scan';

interface Criterion {
  id: VarId;
  label: string;
  operation: string;
  target: string;
  mode: 'flow' | 'burst' | 'quotes';
  hasDay: boolean;
  hasQuery: boolean;
  summary: (read: ReadLike) => string;
  columns: Column<Row>[];
}

const yi = (value: unknown): string => typeof value === 'number' && Number.isFinite(value)
  ? `${number(value / 1e8, 2)} 亿` : missing;

/** An ISO stamp is wider than a third-of-row card; keep the readable part. */
const stamp = (at: string | null | undefined): string => at ? at.replace('T', ' ').slice(0, 16) : '—';

/** Baostock minute bars stamp time as YYYYMMDDHHMMSSmmm. */
const minuteClock = (at: string | undefined): string => {
  const value = at ?? '';
  return /^\d{12}/.test(value) ? `${value.slice(8, 10)}:${value.slice(10, 12)}` : value.slice(11);
};

/**
 * The burst verdict is a number; the line is the evidence a reader can check.
 * The shaded band is the window the detector scored and the dashed line is the
 * session average, so an actual step-change is visible against ordinary flow.
 */
function IntradayLine({item}: {item: Row}) {
  const series = item.series ?? [];
  if (series.length < 2) return null;
  const width = 680, height = 170, left = 10, right = 10, top = 12, bottom = 24;
  const amounts = series.map(point => point.amount);
  const peak = Math.max(...amounts, 1);
  const mean = amounts.reduce((sum, value) => sum + value, 0) / amounts.length;
  const x = (index: number) => left + (width - left - right) * index / (series.length - 1);
  const y = (value: number) => top + (height - top - bottom) * (1 - value / peak);
  const points = series.map((point, index) => `${x(index).toFixed(1)},${y(point.amount).toFixed(1)}`).join(' ');
  const closes = series.map(point => point.close).filter((value): value is number => value != null);
  const low = closes.length ? Math.min(...closes) : 0;
  const high = closes.length ? Math.max(...closes) : 1;
  const priceY = (value: number) => top + (height - top - bottom)
    * (1 - (value - low) / Math.max(high - low, 1e-9));
  const pricePoints = series.map((point, index) => point.close == null ? ''
    : `${x(index).toFixed(1)},${priceY(point.close).toFixed(1)}`).filter(Boolean).join(' ');
  const [from, to] = item.window ?? [0, 0];
  const bandFrom = x(Math.max(0, from));
  const bandTo = x(Math.min(series.length - 1, to));
  const clock = (index: number) => minuteClock(series[Math.max(0, Math.min(series.length - 1, index))]?.at);
  return <div style={{margin: '4px 0 14px'}}>
    <svg viewBox={`0 0 ${width} ${height}`} role="img" style={{width: '100%', height: 'auto', display: 'block'}}
      aria-label={`${item.code} 当日 5 分钟成交额，${clock(from)} 至 ${clock(to)} 异常集中`}>
      <rect x={bandFrom} y={top} width={Math.max(2, bandTo - bandFrom)} height={height - top - bottom}
        fill="currentColor" opacity={0.09} />
      <line x1={left} x2={width - right} y1={y(mean)} y2={y(mean)}
        stroke="currentColor" strokeDasharray="4 4" opacity={0.35} />
      {pricePoints && <polyline points={pricePoints} fill="none" stroke="currentColor"
        strokeWidth={1} opacity={0.42} />}
      <polyline points={points} fill="none" stroke="currentColor" strokeWidth={2}
        strokeLinejoin="round" strokeLinecap="round" />
      {series.map((point, index) => index >= from && index < to
        ? <circle key={index} cx={x(index)} cy={y(point.amount)} r={2.6} fill="currentColor" /> : null)}
      <text x={left} y={height - 5} fontSize={11} opacity={0.6}>{clock(0)}</text>
      <text x={bandFrom} y={height - 5} fontSize={11} textAnchor="middle">{clock(from)}</text>
      <text x={width - right} y={height - 5} fontSize={11} textAnchor="end" opacity={0.6}>{clock(series.length - 1)}</text>
    </svg>
    <div className="muted" style={{fontSize: 11}}>
      峰值 {yi(peak)} · 全天均值 {yi(mean)} · 阴影 = 异常集中 {clock(from)}–{clock(to)} · 粗线成交额 / 细线价格 / 虚线均值
    </div>
  </div>;
}

const statuses: Record<string, {label: string; tone?: 'red' | 'amber'}> = {
  unavailable: {label: '缺少数据'},
  insufficient: {label: '样本不足', tone: 'amber'},
  stale: {label: '数据过期', tone: 'amber'},
  normal: {label: '正常'},
  surge: {label: '放量', tone: 'red'},
};

const isSurge = (read: ReadLike): boolean =>
  !!read.value && (read.value.items ?? []).some(row => row.status === 'surge');

const CRITERIA: Criterion[] = [
  {
    id: 'flow',
    label: '日线同步放量',
    operation: 'radar.flow',
    target: 'apple:radar:flow',
    mode: 'flow',
    hasDay: true,
    hasQuery: true,
    summary: read => {
      if (read.status === 'pending') return '正在核对日线水位…';
      if (read.error) return '读取失败';
      const value = read.value;
      if (!value) return '等待读取';
      if (value.state === 'unavailable') return '数据未入库，尚未扫描';
      if (value.state === 'signal') {
        const day = value.items[0]?.date ?? value.as_of;
        const same = value.items.filter(row => row.date === day);
        return `${day} · ${same[0]?.active_count ?? same.length} 只 · ${yi(same.reduce((sum, row) => sum + (row.amount ?? 0), 0))}`;
      }
      return `已扫描至 ${value.watermark ?? '—'} · 无同步放量`;
    },
    columns: [
      {label: '日期', render: row => <time dateTime={row.date}>{row.date}</time>},
      {label: '代码', render: row => row.code},
      {label: '基金', render: row => row.name},
      {label: '成交额', align: 'right', render: row => yi(row.amount)},
      {label: '20日中位数', align: 'right', render: row => yi(row.baseline)},
      {label: '放大', align: 'right', render: row => row.ratio == null ? missing : <Tag tone={row.ratio >= 2 ? 'red' : 'amber'}>{number(row.ratio, 1)}×</Tag>},
      {label: '同步', align: 'right', render: row => row.active_count == null ? missing : `${row.active_count} 只`},
    ],
  },
  {
    id: 'intraday',
    label: '分时集中买入',
    operation: 'radar.intraday',
    target: 'apple:radar:intraday',
    mode: 'burst',
    hasDay: true,
    hasQuery: false,
    summary: read => {
      if (read.status === 'pending') return '正在扫描当日 5 分钟成交…';
      if (read.error) return '读取失败';
      const value = read.value;
      if (!value) return '等待读取';
      if (value.state === 'unavailable') return '数据源不可用，未扫描';
      if (value.state === 'signal')
        return `${value.watermark ?? value.date} · ${value.burst_count ?? value.items.length}/${value.scored_count ?? 0} 只集中买入`;
      return `已扫描至 ${value.watermark ?? '—'} · 当日无集中买入`;
    },
    columns: [
      {label: '日期', render: row => <time dateTime={row.date}>{row.date}</time>},
      {label: '代码', render: row => row.code},
      {label: '集中时段', render: row => <time dateTime={row.at}>{minuteClock(row.at)}</time>},
      {label: '超额集中', align: 'right', render: row => row.residual_share == null ? missing : <Tag tone="red">+{number(row.residual_share * 100, 1)}%</Tag>},
      {label: '全天成交', align: 'right', render: row => yi(row.amount)},
      {label: '5分钟样本', align: 'right', render: row => number(row.samples ?? 0, 0)},
    ],
  },
  {
    id: 'scan',
    label: '盘中放量',
    operation: 'radar.scan',
    target: 'apple:radar:scan',
    mode: 'quotes',
    hasDay: false,
    hasQuery: true,
    summary: read => {
      if (read.status === 'pending') return '正在核对盘中报价…';
      if (read.error) return '读取失败';
      const value = read.value;
      if (!value) return '等待读取';
      const surge = (value.items ?? []).filter(row => row.status === 'surge').length;
      return surge ? `${surge} 只放量 / 共 ${value.items.length} 只`
        : `${value.items.length} 只监测中 · 快照 ${stamp(value.as_of)}`;
    },
    columns: [
      {label: '代码', render: row => row.code},
      {label: '名称', render: row => row.name},
      {label: '状态', render: row => {
        const status = statuses[row.status ?? ''] ?? {label: row.status ?? missing};
        return <Tag tone={status.tone}>{status.label}</Tag>;
      }},
      {label: '成交额', align: 'right', render: row => amount(row.amount)},
      {label: '倍数', align: 'right', render: row => row.ratio == null ? missing : `${number(row.ratio, 1)}×`},
      {label: '样本', align: 'right', render: row => number(row.samples ?? 0, 0)},
    ],
  },
];

/** One row of the daily verdict timeline (radar.daily). */
interface DayFund {
  code: string;
  name: string;
  amount: number;
  baseline: number;
  ratio: number;
  year_pct: number | null;
  active: boolean;
}
interface DayVerdict {
  date: string;
  verdict: 'signal' | 'clear';
  reason: string;
  funds: DayFund[];
  active_count: number;
  scored: number;
  total_amount: number;
}
interface DailyResult {
  state?: 'signal' | 'clear' | 'unavailable';
  watermark: string | null;
  as_of: string | null;
  days: DayVerdict[];
  available?: boolean;
  min_breadth?: number;
}

/** VIX is market-risk context, not a fourth national-team criterion. */
interface VixResult {
  state: 'signal' | 'clear' | 'unavailable';
  as_of: string | null;
  level: number | null;
  pct: number | null;
  change: number | null;
  regime: string;
  days: {date: string; close: number; pct: number}[];
  available: boolean;
}

/**
 * One line chart, two sizes: a word-sized sparkline for the summary card and
 * a full-width trend for the detail page. Same data, same geometry, so the
 * shape a reader glances at is the shape they then study — no second chart
 * engine, no axes on the sparkline (Tufte: erase everything that isn't data).
 */
function TrendLine({days, value, field, format = v => number(v, 2), large = false, highlight}: {
  days: {date: string}[];
  value: (day: {date: string}) => number;
  field: string;
  format?: (value: number) => string;
  large?: boolean;
  highlight?: (day: {date: string}) => boolean;
}) {
  const [hover, setHover] = useState<number | null>(null);
  if (days.length < 2) return null;
  const values = days.map(value);
  const low = Math.min(...values), high = Math.max(...values);
  const peak = values.indexOf(high);
  const span = Math.max(high - low, 1e-9);
  const w = large ? 680 : 100, h = large ? 180 : 22;
  const pad = large ? 14 : 1;
  const x = (index: number) => pad + (w - pad * 2) * index / (days.length - 1);
  const y = (v: number) => large
    ? pad + (h - pad * 2 - 16) * (1 - (v - low) / span)
    : 20 - 18 * (v - low) / span;
  const points = days.map((day, index) => `${x(index).toFixed(1)},${y(value(day)).toFixed(1)}`).join(' ');
  const active = large && hover != null ? hover : null;

  // Hold the pointer anywhere in the plot and snap to the nearest x — the
  // reader should not have to hit a 3px dot. Crosshair, highlighted point and
  // the value bubble are one unit aimed at the same observation.
  const onMove = (event: React.MouseEvent<SVGSVGElement>) => {
    if (!large) return;
    const box = event.currentTarget.getBoundingClientRect();
    const ratio = (event.clientX - box.left) / box.width;
    const index = Math.round(ratio * (days.length - 1));
    setHover(Math.max(0, Math.min(days.length - 1, index)));
  };

  return <div className={`trend${large ? ' trend-lg' : ''}`}>
    <svg viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none" role="img"
      aria-label={`近 ${days.length} 个交易日 ${field} 走势，峰值 ${format(high)}`}
      onMouseMove={onMove} onMouseLeave={() => setHover(null)}
      style={{width: '100%', height: large ? h : 22, display: 'block'}}>
      {large && <>
        <line x1={pad} x2={w - pad} y1={y(high)} y2={y(high)} className="trend-guide" />
        <line x1={pad} x2={w - pad} y1={y(low)} y2={y(low)} className="trend-guide" />
      </>}
      <polyline points={points} fill="none" stroke="currentColor"
        strokeWidth={large ? 2.2 : 1.2} strokeLinejoin="round" strokeLinecap="round"
        vectorEffect="non-scaling-stroke" />
      {large && highlight && days.map((day, index) => highlight(day)
        ? <circle key={index} cx={x(index)} cy={y(value(day))} r={3.5} className="trend-peak" /> : null)}
      {large && <circle cx={x(peak)} cy={y(high)} r={4.5} className="trend-peak" />}
      {active != null && <>
        <line x1={x(active)} x2={x(active)} y1={pad} y2={h - 18} className="trend-cross" />
        <circle cx={x(active)} cy={y(value(days[active]))} r={5} className="trend-dot" />
      </>}
      {large && <text x={pad} y={h - 3} className="trend-axis">{days[0].date.slice(5)}</text>}
      {large && <text x={w - pad} y={h - 3} className="trend-axis" textAnchor="end">
        {days[days.length - 1].date.slice(5)}</text>}
    </svg>
    {active != null && <div className="trend-tip" style={{
      left: `${100 * x(active) / w}%`,
      transform: `translateX(${active < days.length / 2 ? '0' : '-100%'})`,
    }}>
      <time dateTime={days[active].date}>{days[active].date}</time>
      <b>{format(value(days[active]))}</b>
      {highlight?.(days[active]) && <span className="trend-tip-flag">近一年高位</span>}
    </div>}
  </div>;
}

function lampOf(read: ReadLike, signal: boolean): {level: LampLevel; active: boolean} {
  if (read.status === 'pending') return {level: 'ok', active: true};
  if (read.error || !read.value) return {level: 'error', active: false};
  if (read.value.state === 'unavailable') return {level: 'warn', active: false};
  return {level: signal ? 'ok' : 'idle', active: false};
}

/**
 * The verdict is deliberately conservative. A concentrated-buy reading is the
 * strongest evidence; synchronous daily turnover is only a lead; a live quote
 * surge alone cannot date a conclusion. Never upgrade a lead into a claim of
 * entry, and never call an unscanned day "no signal".
 */
function judge(flow: ReadLike, intraday: ReadLike, scan: ReadLike): {level: LampLevel; active: boolean; text: string} {
  if (flow.status === 'pending' || intraday.status === 'pending' || scan.status === 'pending')
    return {level: 'ok', active: true, text: '正在核对三个判据…'};
  const error = [flow, intraday, scan].map(read => read.error).filter(Boolean).join('；');
  if (error) return {level: 'error', active: false, text: errorMessage(error)};
  if (intraday.value?.state === 'signal')
    return {level: 'ok', active: false,
      text: `${intraday.value.watermark ?? intraday.value.date} · 出现分时集中买入迹象，多只宽基在同一时段异常买入`};
  if (flow.value?.state === 'signal')
    return {level: 'warn', active: false,
      text: `最近信号 ${flow.value.as_of ?? '—'} · 多只宽基同步放量，仅为疑点，尚无集中买入证据`};
  if (isSurge(scan))
    return {level: 'warn', active: false,
      text: `盘中 ${(scan.value?.items ?? []).filter(row => row.status === 'surge').length} 只放量，快照异动，尚不构成入场证据`};
  const states = [flow.value?.state, intraday.value?.state];
  if (!flow.value || !intraday.value || states.includes('unavailable'))
    return {level: 'warn', active: false, text: '数据尚未齐备，尚不能判定是否入场'};
  const watermark = flow.value.watermark ?? intraday.value.watermark ?? '—';
  return {level: 'idle', active: false, text: `已扫描至 ${watermark} · 无国家队入场迹象`};
}

/**
 * A radar is a sub-second query, not a long job. A fake progress bar would
 * imply work in flight that does not exist. What the reader actually needs is
 * the evidence state: is this "scanned, nothing found" or "never scanned"?
 * The lamp breathes only while the read is genuinely pending; once settled it
 * holds still and the words name the state.
 */
function ScanStatus({result, mode}: {
  result: {status: string; value?: Result; error?: string};
  mode: 'flow' | 'burst' | 'quotes';
}) {
  const pending = result.status === 'pending';
  const value = result.value;
  const kind = mode;
  const level = pending ? 'ok' : result.error || !value
    ? 'error' : value.state === 'unavailable' ? 'warn'
      : value.state === 'signal' ? 'ok' : 'idle';
  const label = pending
    ? (kind === 'burst' ? '正在扫描当日 5 分钟成交…（每天一次）'
      : kind === 'quotes' ? '正在核对盘中报价…' : '正在核对数据水位…')
    : result.error ? errorMessage(result.error)
      : !value ? '等待读取'
        : kind === 'quotes' ? `最近报价 ${value.as_of ?? '—'} · 盘中快照`
          : kind === 'burst' ? `已扫描 ${value.watermark ?? '—'} · ${
              value.state === 'signal' ? `${value.burst_count ?? 0}/${value.scored_count ?? 0} 只集中买入`
                : value.state === 'unavailable' ? '数据源不可用' : '当日无集中买入'}`
            : value.state === 'unavailable' ? '数据未入库，尚未扫描'
              : value.state === 'signal' ? `已扫描至 ${value.watermark ?? '—'} · 最近信号 ${value.as_of ?? '—'}`
                : `已扫描至 ${value.watermark ?? '—'} · 该日之后无新信号`;
  return <div className="module-summary" role="status">
    <Lamp level={level} active={pending} />
    <span>{label}</span>
  </div>;
}

export function RadarOverview() {
  const flow = useOperation<Result>('apple:radar:flow', 'radar.flow', {});
  const intraday = useOperation<Result>('apple:radar:intraday', 'radar.intraday', {});
  const scan = useOperation<Result>('apple:radar:scan', 'radar.scan', {});
  const reads: Record<VarId, ReadLike> = {flow, intraday, scan};
  const verdict = judge(flow, intraday, scan);

  return <section data-od-id="radar-page">
    <PageHead eyebrow="Signal" title="雷达"
      subtitle="国家队入场是一个结论，三个口径是判定变量，不是三个独立雷达。" />
    <div className="radar-cards">
      <Card title={<a className="card-link" href={href({name: 'radarTarget', target: 'daily'})}>国家队入场</a>}
        hint="3 项判据">
        <div className="module-summary" role="status">
          <Lamp level={verdict.level} active={verdict.active} />
          <span>{verdict.text}</span>
        </div>
        <div className="module-facts">
          {CRITERIA.map(item => {
            const read = reads[item.id];
            const lamp = lampOf(read, item.id === 'scan' ? isSurge(read) : read.value?.state === 'signal');
            return <div className="module-fact" key={item.id}>
              <Lamp level={lamp.level} active={lamp.active} />
              <span className="lb">{item.label}</span>
              <span className="num">{item.summary(read)}</span>
            </div>;
          })}
        </div>
        <details className="radar-note">
          <summary>判定口径</summary>
          <p>分时集中买入最接近国家队口径；日线同步放量只是疑点，持续买入会抬高基线，单看倍数反而漏报；盘中放量只是当前快照，非收盘定性。放量不等于入场，只有多只宽基在同一时段异常集中才计入信号。每个变量都标明已扫描到哪一天，「无信号」与「未扫描」分开显示。</p>
        </details>
      </Card>
      <VixCard />
    </div>
  </section>;
}

/** VIX gets its own radar card: market risk is a separate target, not a
 * fourth national-team criterion. The card is a glance — one number, one
 * shape, one baseline. The full trend lives behind the drill-down. */
function VixCard() {
  const vix = useOperation<VixResult>('apple:radar:vix', 'radar.vix', {});
  const value = vix.value;
  return <Card title={<a className="card-link" href={href({name: 'radarTarget', target: 'vix'})}>VIX 波动率</a>}
    hint="FRED VIXCLS">
    <div className="module-summary" role="status">
      <Lamp level={vix.status === 'pending' ? 'ok' : !value?.available ? 'warn'
        : value.state === 'signal' ? 'error' : 'idle'} active={vix.status === 'pending'} />
      <span>{vix.status === 'pending' ? '正在读取 VIX…'
        : vix.error ? errorMessage(vix.error)
          : !value ? '等待读取'
            : !value.available ? '数据源不可用'
              : `${value.as_of} · ${value.regime} · 近一年 ${((value.pct ?? 0) * 100).toFixed(0)}% 分位`}</span>
    </div>
    {value?.available && <div className="radar-vix-line">
      <b className="radar-vix-num">{number(value.level ?? 0, 2)}</b>
      <div className="radar-vix-delta">
        <div className="muted">较上一交易日</div>
        <div>{value.change == null ? missing
          : <Tag tone={value.change >= 0 ? 'red' : undefined}>
              {value.change >= 0 ? '+' : ''}{number(value.change, 2)}</Tag>}</div>
      </div>
      <div className="radar-vix-spark">
        <TrendLine days={value.days} value={d => (d as VixResult['days'][number]).close} field="VIX" />
      </div>
    </div>}
    <details className="radar-note">
      <summary>怎么读</summary>
      <p>VIX 是标普 500 未来 30 天预期波动幅度，方向中性；跨周期看分位不看绝对线。点卡片看近 40 日走势。</p>
    </details>
  </Card>;
}

/** VIX detail: one full-width trend replaces the old forty-row table. The
 * sparkline on the card and this line are the same series at two scales. */
function VixDetail() {
  const vix = useOperation<VixResult>('apple:radar:vix', 'radar.vix', {});
  const value = vix.value;
  return <section data-od-id="radar-page">
    <PageHead eyebrow="Signal" title="VIX 波动率"
      subtitle="标普 500 未来 30 天预期波动幅度。方向中性，高 VIX 不等于继续下跌；跨周期看分位。"
      actions={<>
        <button className="btn sm" type="button" onClick={() => go({name: 'radar'})}>返回雷达</button>
        <button className="btn" type="button" disabled={vix.status === 'pending'}
          onClick={() => void vix.invoke()}>刷新</button>
      </>} />
    <div className="module-summary" role="status">
      <Lamp level={vix.status === 'pending' ? 'ok' : !value?.available ? 'warn'
        : value.state === 'signal' ? 'error' : 'idle'} active={vix.status === 'pending'} />
      <span>{vix.status === 'pending' ? '正在读取 VIX…'
        : vix.error ? errorMessage(vix.error)
          : !value ? '等待读取'
            : !value.available ? '数据源不可用'
              : `${value.as_of} · ${value.level?.toFixed(2)} · ${value.regime} · 近一年 ${((value.pct ?? 0) * 100).toFixed(0)}% 分位`}</span>
    </div>
    <Card title="近 40 个交易日" hint="FRED VIXCLS · Cboe 官方收盘">
      {!value?.available ? <Empty busy={vix.status === 'pending'}>{vix.error ? '读取失败' : '等待读取 VIX'}</Empty>
        : <TrendLine large days={value.days} value={d => (d as VixResult['days'][number]).close}
            field="VIX" highlight={d => (d as VixResult['days'][number]).pct >= 0.9} />}
      {value?.available && <div className="inline" style={{gap: 20, marginTop: 10, fontSize: 12}}>
        <span className="muted">区间最高 <b>{number(Math.max(...value.days.map(d => d.close)), 2)}</b></span>
        <span className="muted">区间最低 <b>{number(Math.min(...value.days.map(d => d.close)), 2)}</b></span>
        <span className="muted">鼠标移到线上看每日数值</span>
      </div>}
      <div className="muted" style={{fontSize: 12, marginTop: 8}}>
        实心圆点 = 近一年分位 ≥ 90% 的交易日。本页与国家队入场判定相互独立。
      </div>
    </Card>
  </section>;
}

/**
 * One daily verdict at a time. The old page split the same conclusion into
 * three tabs keyed by operation, which made the reader stitch the evidence
 * together. Here each row is a day's answer; expanding it shows the funds and
 * the 5-minute window behind that answer (JDL L3 + L5 evidence drill-down).
 */
export function RadarDetail({id}: {id?: string}) {
  // The date lives in the URL. Clicking a row navigates to a real page, so the
  // answer lands at the top of the viewport instead of under forty table rows.
  const day = /^\d{4}-\d{2}-\d{2}$/.test(id ?? '') ? id! : '';
  const [scanRequest, setScanRequest] = useState<{day: string; codes: string[]} | null>(null);
  const result = useOperation<DailyResult>('apple:radar:daily', 'radar.daily', {days: 40});
  const pending = result.status === 'pending';
  const days = result.value?.days ?? [];
  const chosen = days.find(item => item.date === day);
  const intraday = useOperation<Result>('apple:radar:intraday', 'radar.intraday',
    scanRequest ?? {}, false);

  const abnormal = chosen?.funds.filter(fund => fund.active) ?? [];
  // On a quiet day there is no active basket to follow, so show the largest
  // few funds instead of leaving the reader with an empty chart.
  const focus = abnormal.length ? abnormal : (chosen?.funds ?? []).slice(0, 5);
  const scan = (target: string) => {
    const codes = focus.map(fund => fund.code);
    if (!codes.length) return;
    const request = {day: target, codes};
    setScanRequest(request);
    void intraday.invoke(request);
  };

  // Opening a day must answer both questions at once: which ETFs were abnormal
  // and where the buying landed. One narrow scan per day, never one per row.
  useEffect(() => {
    if (day && chosen && scanRequest?.day !== day) scan(day);
  }, [day, chosen?.date]);

  return <section data-od-id="radar-page">
    <PageHead eyebrow="Signal" title="国家队入场"
      subtitle="每天一个结论：哪些 ETF 异常、处于近一年什么位置、成交集中在哪一刻。点日期进入详情。"
      actions={<>
        <button className="btn sm" type="button" onClick={() => go({name: 'radar'})}>返回雷达</button>
        <button className="btn sm" type="button"
          onClick={() => go({name: 'radarTarget', target: 'daily'})}>全部日期</button>
        <button className="btn" type="button" disabled={pending} onClick={() => void result.invoke()}>刷新</button>
      </>} />
    <div className="module-summary" role="status">
      <Lamp level={pending ? 'ok' : result.error || !result.value ? 'error'
        : result.value.state === 'signal' ? 'ok' : 'idle'} active={pending} />
      <span>{pending ? '正在核对每日结论…'
        : result.error ? errorMessage(result.error)
          : !result.value ? '等待读取'
            : result.value.state === 'signal'
              ? `已扫描至 ${result.value.watermark ?? '—'} · 最近疑点 ${result.value.as_of ?? '—'}`
              : `已扫描至 ${result.value.watermark ?? '—'} · 期间无同步放量疑点`}</span>
    </div>
    {result.value && result.value.available === false && <Notice>数据尚未入库，无法给出每日结论。</Notice>}

    {chosen && <Card title={`${chosen.date} · 国家队入场判定`}
      hint="结论 → 哪些 ETF 异常 → 分时行情线">
      <div className="module-summary" role="status">
        <Lamp level={chosen.verdict === 'signal' ? 'warn' : 'idle'} />
        <span><Tag tone={chosen.verdict === 'signal' ? 'red' : undefined}>
          {chosen.verdict === 'signal' ? '有入场疑点' : '无信号'}</Tag> {chosen.reason}</span>
      </div>
      <div className="muted" style={{fontSize: 12, margin: '12px 0 6px'}}>
        哪些 ETF 明显异常（{abnormal.length} 只）· 成交额相对近一年所处位置
      </div>
      <DataTable<DayFund>
        columns={[
          {label: '基金', render: row => <span title={row.code}>{row.name} · {row.code}</span>},
          {label: '成交额', align: 'right', render: row => yi(row.amount)},
          {label: '20日中位', align: 'right', render: row => yi(row.baseline)},
          {label: '放大', align: 'right', render: row => <Tag tone={row.ratio >= 2 ? 'red' : 'amber'}>{number(row.ratio, 1)}×</Tag>},
          {label: '近一年分位', align: 'right', render: row => row.year_pct == null ? missing
            : <Tag tone={row.year_pct >= 0.95 ? 'red' : undefined}>{number(row.year_pct * 100, 0)}%</Tag>},
        ]}
        rows={abnormal.length ? abnormal : chosen.funds}
        empty="当日无可比对基金" />

      <div className="inline" style={{margin: '16px 0 6px', gap: 8}}>
        <span className="muted" style={{fontSize: 12}}>行情线：5 分钟成交额，阴影为异常集中窗口</span>
        <button className="btn sm" type="button" disabled={intraday.status === 'pending'}
          onClick={() => scan(chosen.date)}>重新扫描分时</button>
      </div>
      {scanRequest?.day === chosen.date && <ScanStatus result={intraday} mode="burst" />}
      {(scanRequest?.day === chosen.date ? intraday.value?.items ?? [] : []).map(item =>
        <div key={item.code} style={{marginTop: 10}}>
          <div style={{fontSize: 13}}>
            <b>{item.code}</b> · {minuteClock(item.at)} 起异常集中
            {item.residual_share != null && <Tag tone="red">+{number(item.residual_share * 100, 1)}%</Tag>}
          </div>
          <IntradayLine item={item} />
        </div>)}
    </Card>}

    <Card title="逐日结论" hint="点任意一天进入该日详情" flush>
      {!result.value ? <Empty busy={pending}>{result.error ? '结论读取失败' : '等待读取每日结论'}</Empty>
        : <DataTable<DayVerdict>
            columns={[
              {label: '日期', render: row => <time dateTime={row.date}>{row.date}</time>},
              {label: '结论', render: row => <Tag tone={row.verdict === 'signal' ? 'red' : undefined}>
                {row.verdict === 'signal' ? '有入场疑点' : '无信号'}</Tag>},
              {label: '理由', render: row => <span title={row.reason}>{row.reason}</span>},
              {label: '同步', align: 'right', render: row => `${row.active_count}/${row.scored}`},
              {label: '合计成交', align: 'right', render: row => yi(row.total_amount)},
            ]}
            rows={days}
            empty="近期没有可判定的交易日"
            onRow={row => go({name: 'radarTarget', target: row.date})} />}
    </Card>
  </section>;
}

export default function Radar({id}: {id?: string}) {
  if (!id) return <RadarOverview />;
  if (id === 'vix') return <VixDetail />;
  return <RadarDetail id={id} />;
}
