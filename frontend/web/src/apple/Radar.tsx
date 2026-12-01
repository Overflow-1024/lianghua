import {useState} from 'react';
import {useOperation} from '../interaction/model';
import {go} from '../app/router';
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
  desc: string;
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

/** Baostock minute bars stamp time as YYYYMMDDHHMMSSmmm. */
const minuteClock = (at: string | undefined): string => {
  const value = at ?? '';
  return /^\d{12}/.test(value) ? `${value.slice(8, 10)}:${value.slice(10, 12)}` : value.slice(11);
};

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
    desc: '同一天至少 5 只核心宽基同步放量。看的是一篮子同步买入，不是单只相对自己历史翻几倍——持续买入会抬高基线，反而漏掉真正的天量。放量是疑点，不是入场的证明。',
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
    desc: '最接近国家队的口径：拉取当日 5 分钟成交额，剔除开盘/收盘集合竞价与全天 U 型分布后，看是否有 5 只以上宽基在同一时段异常集中买入。散户涌入也会放量，但不会集中在同一瞬间。每天只扫一次，算完即弃，不占本地内存。',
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
    desc: 'ETF 当前时刻成交额相对过去 20 个交易日同一时刻的中位数。只是盘中快照，非收盘定性，权重最低。',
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
        : `${value.items.length} 只监测中 · 快照 ${value.as_of ?? '—'}`;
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
      subtitle="国家队入场是一个结论。下面三个口径是判定它的变量，不是三个独立雷达。" />
    <Card title="国家队入场" hint="radar.flow · radar.intraday · radar.scan"
      extra={<button className="btn sm" type="button" aria-label="进入国家队入场明细"
        onClick={() => go({name: 'radarTarget', target: 'daily'})}>进入</button>}>
      <div className="module-summary" role="status">
        <Lamp level={verdict.level} active={verdict.active} />
        <span>{verdict.text}</span>
      </div>
      <div className="module-facts">
        {CRITERIA.map(item => {
          const read = reads[item.id];
          const lamp = lampOf(read, item.id === 'scan' ? isSurge(read) : read.value?.state === 'signal');
          return <div className="module-fact" key={item.id} title={item.desc}>
            <Lamp level={lamp.level} active={lamp.active} />
            <span className="lb">{item.label}</span>
            <span className="num">{item.summary(read)}</span>
          </div>;
        })}
      </div>
      <div className="muted" style={{fontSize: 12}}>
        分时集中买入最接近国家队口径；日线同步放量只是疑点，持续买入会抬高基线，单看倍数反而漏报；盘中放量只是当前快照，非收盘定性。放量不等于入场，只有多只宽基在同一时段异常集中才计入信号。每个变量都标明已扫描到哪一天，「无信号」与「未扫描」分开显示。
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
  // A deep link carries the day, not a variable name — the route stays stable.
  const [selected, setSelected] = useState(/^\d{4}-\d{2}-\d{2}$/.test(id ?? '') ? id! : '');
  const [scanRequest, setScanRequest] = useState<{day: string; codes: string[]} | null>(null);
  const result = useOperation<DailyResult>('apple:radar:daily', 'radar.daily', {days: 40});
  const pending = result.status === 'pending';
  const days = result.value?.days ?? [];
  const chosen = days.find(day => day.date === selected);
  // Daily bars answer "which day"; Baostock minute bars are a slow remote read,
  // so they are fetched only on an explicit request. Expanding a row must never
  // block on a 15 s network scan — that is a different question, asked on demand.
  const intraday = useOperation<Result>('apple:radar:intraday', 'radar.intraday',
    scanRequest ?? {}, false);

  return <section data-od-id="radar-page">
    <PageHead eyebrow="Signal" title="国家队入场"
      subtitle="每一天一个结论：有没有国家队痕迹、理由、指向哪些基金、处于近一年什么位置。点某天看分时证据。"
      actions={<>
        <button className="btn sm" type="button" onClick={() => go({name: 'radar'})}>返回雷达</button>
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
    <Card flush>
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
            onRow={row => setSelected(current => {
              const next = current === row.date ? '' : row.date;
              if (next !== current) setScanRequest(null);
              return next;
            })} />}
    </Card>
    {chosen && <Card title={`${chosen.date} · 证据`} hint="日线同步放量 + 5 分钟集中买入"
      extra={<button className="btn sm" type="button" onClick={() => setSelected('')}>收起</button>}>
      <div className="muted" style={{fontSize: 12, marginBottom: 8}}>{chosen.reason}</div>
      <div className="muted" style={{fontSize: 12, marginBottom: 6}}>日线：哪些基金放量、处于近一年什么位置</div>
      <DataTable<DayFund>
        columns={[
          {label: '基金', render: row => <span title={row.code}>{row.name}</span>},
          {label: '成交额', align: 'right', render: row => yi(row.amount)},
          {label: '20日中位', align: 'right', render: row => yi(row.baseline)},
          {label: '放大', align: 'right', render: row => <Tag tone={row.ratio >= 2 ? 'red' : 'amber'}>{number(row.ratio, 1)}×</Tag>},
          {label: '近一年分位', align: 'right', render: row => row.year_pct == null ? missing
            : <Tag tone={row.year_pct >= 0.95 ? 'red' : undefined}>{number(row.year_pct * 100, 0)}%</Tag>},
        ]}
        rows={chosen.funds}
        empty="当日无可比对基金" />
      <div className="inline" style={{margin: '12px 0 6px', gap: 8}}>
        <span className="muted" style={{fontSize: 12}}>分时：哪只基金在什么时段集中买入</span>
        <button className="btn sm" type="button" disabled={intraday.status === 'pending'}
          onClick={() => {
            const codes = chosen.funds.filter(fund => fund.active).map(fund => fund.code);
            const request = {day: chosen.date, codes};
            setScanRequest(request);
            void intraday.invoke(request);
          }}>扫描分时证据</button>
      </div>
      {scanRequest && <ScanStatus result={intraday} mode="burst" />}
      <DataTable<Row>
        columns={[
          {label: '基金', render: row => row.code},
          {label: '集中时段', render: row => {
            return <time dateTime={row.at}>{minuteClock(row.at)}</time>;
          }},
          {label: '超额集中', align: 'right', render: row => row.residual_share == null ? missing
            : <Tag tone="red">+{number(row.residual_share * 100, 1)}%</Tag>},
          {label: '全天成交', align: 'right', render: row => yi(row.amount)},
          {label: '5分钟样本', align: 'right', render: row => number(row.samples ?? 0, 0)},
        ]}
        rows={scanRequest ? intraday.value?.items ?? [] : []}
        empty={!scanRequest ? '点「扫描分时证据」查看该日分时'
          : intraday.value?.state === 'unavailable' ? '该日分时数据不可用' : '该日无集中买入迹象'} />
    </Card>}
  </section>;
}

export default function Radar({id}: {id?: string}) {
  return id ? <RadarDetail id={id} /> : <RadarOverview />;
}
