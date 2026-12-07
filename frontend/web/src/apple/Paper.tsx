import {useEffect, useMemo, useState} from 'react';
import Chart from '../shared/chart';
import type {BenchmarkSeries} from '@display/research/port';
import {useOperation} from '../interaction/model';
import {day, percent} from '../shared/format';
import {Card, Empty, Lamp, Notice, PageHead, Segmented, Tag} from './ui';

interface PaperTrade {
  symbol: string;
  side: string;
  shares: number;
  price: number;
  gross_amount: number;
  commission?: number;
  stamp_duty?: number;
  transfer_fee?: number;
  reason?: string;
}
interface PaperOrder {symbol: string; side: string; shares: number; reason?: string}
interface PaperTarget {
  source_id?: string;
  as_of?: string;
  weights?: Record<string, number>;
  reasons?: Record<string, string>;
}
interface PaperPlan {
  as_of: string;
  next_session: string;
  orders: PaperOrder[];
  decisions?: {symbol: string; status: string; reason: string}[];
  target?: PaperTarget | null;
  created_at?: string;
}
interface PaperSession {
  at: string;
  executed_at: string;
  source?: string;
  cash: number;
  positions: Record<string, number>;
  cost_basis?: Record<string, number>;
  trades?: PaperTrade[];
  cancelled?: PaperOrder[];
  executed_plan?: PaperPlan;
  open_marks?: Record<string, number>;
}
interface PaperLiveMark {
  name?: string;
  shares: number;
  cost: number;
  open: number;
  previous_close: number;
  price: number;
  market_value: number;
  pnl: number;
  pnl_pct: number | null;
  change_pct: number | null;
  data_at?: string;
}
interface PaperLive {
  at: string;
  quote_at?: string;
  phase?: 'trading' | 'lunch' | 'post_close';
  cash: number;
  market_value: number;
  equity: number;
  positions: Record<string, number>;
  change: number;
  change_pct: number | null;
  since_start_pct: number | null;
  marks?: Record<string, PaperLiveMark>;
}
interface PaperRow {
  at: string;
  equity: number;
  cash?: number;
  positions?: Record<string, number>;
  trades?: PaperTrade[];
  executed_plan?: PaperPlan;
  cancelled?: PaperOrder[];
}
interface PaperReport {
  job?: {status: string; error?: string};
  config: string | null;
  strategy: string | null;
  paper_start: string | null;
  initial_cash: number | null;
  baseline: number | null;
  rows: PaperRow[];
  plan: PaperPlan | null;
  session?: PaperSession | null;
  live?: PaperLive | null;
  today: {at: string; equity: number; cash?: number; positions?: Record<string, number>; trades?: PaperTrade[]} | null;
  previous: {at: string; equity: number} | null;
  change: number | null;
  change_pct: number | null;
  since_start_pct: number | null;
  days: number;
}

type BlotterTab = 'orders' | 'positions' | 'ledger';
type LogFilter = 'all' | 'trades' | 'plans';

const BENCHMARKS: {id: string; name: string; color: string}[] = [
  {id: 'nasdaq_composite', name: '纳斯达克', color: '#8154a8'},
  {id: 'hs300', name: '沪深300', color: '#0071e3'},
  {id: 'sse_composite', name: '上证', color: '#c58b12'},
  {id: 'chinext', name: '创业板', color: '#16875d'},
];

const MUTED = '#a1a1a6';
const LOG_PREVIEW_ITEMS = 6;
const LOG_PAGE_DAYS = 30;
const LEDGER_PAGE_ROWS = 60;

function normalized(points: {at: string; equity: number}[]) {
  const base = points[0]?.equity;
  return points.map(row => (base ? row.equity / base : 1));
}

function money(value: number | null | undefined, digits = 0): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return '—';
  return '¥' + value.toLocaleString('zh-CN', {maximumFractionDigits: digits});
}

function signedMoney(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return '—';
  const sign = value > 0 ? '+' : value < 0 ? '−' : '';
  return `${sign}¥${Math.abs(value).toLocaleString('zh-CN', {maximumFractionDigits: 0})}`;
}

function signedPct(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return '—';
  const sign = value > 0 ? '+' : '';
  return `${sign}${percent(value)}`;
}

function formatStamp(raw: string | undefined): string {
  if (!raw) return '—';
  return raw.replace('T', ' ').slice(0, 19);
}

function planSummary(plan: PaperPlan): {buys: number; sells: number; text: string} {
  let buys = 0;
  let sells = 0;
  for (const order of plan.orders) {
    if (order.side.toLowerCase() === 'buy') buys++;
    else sells++;
  }
  if (!plan.orders.length) return {buys: 0, sells: 0, text: '什么都不做'};
  if (buys && sells) return {buys, sells, text: `买 ${buys} · 卖 ${sells}`};
  return buys ? {buys, sells: 0, text: `买 ${buys} 只`} : {buys: 0, sells, text: `卖 ${sells} 只`};
}

function tradeSummary(trades: PaperTrade[]): string {
  let buys = 0;
  let sells = 0;
  for (const t of trades) {
    if (t.side.toLowerCase() === 'buy') buys++;
    else sells++;
  }
  if (!trades.length) return '持仓观望';
  if (buys && sells) return `买 ${buys} · 卖 ${sells}`;
  return buys ? `买入 ${buys} 只` : `卖出 ${sells} 只`;
}

function targetExposure(plan: PaperPlan | null): number | null {
  const weights = plan?.target?.weights;
  if (!weights) return null;
  const entries = Object.values(weights);
  if (!entries.length) return 0;
  return entries.reduce((sum, w) => sum + (Number.isFinite(w) ? w : 0), 0);
}

function PlanTimelineBlock({
  plan,
  badge,
  accent,
  expanded,
  onToggleExpand,
}: {
  plan: PaperPlan;
  badge: string;
  accent?: boolean;
  expanded: boolean;
  onToggleExpand: () => void;
}) {
  const at = formatStamp(plan.created_at ?? plan.as_of);
  const summary = planSummary(plan);
  const orders = plan.orders;
  const decisions = plan.decisions ?? [];
  const totalOrders = orders.length;
  const shownOrders = expanded ? orders : orders.slice(0, LOG_PREVIEW_ITEMS);
  const hiddenCount = totalOrders - shownOrders.length;

  return <div className={`paper-log-entry${accent ? ' is-pending' : ''}`}>
    <div className="paper-log-head">
      <div className="paper-log-title">
        <Tag tone={accent ? 'blue' : undefined}>{badge}</Tag>
        <span className="paper-log-session">适用交易日 <b className="mono">{plan.next_session}</b></span>
      </div>
      <time className="paper-log-time mono">{at}</time>
    </div>
    <div className="paper-log-items">
      {shownOrders.map((o, i) => {
        const isBuy = o.side.toLowerCase() === 'buy';
        return <div className="paper-log-line" key={`${o.symbol}-${i}`}>
          <Tag tone={isBuy ? 'red' : 'green'}>{isBuy ? '准备买入' : '准备卖出'}</Tag>
          <span className="mono paper-sym">{o.symbol}</span>
          <span className="num">{o.shares.toLocaleString('zh-CN')} 股</span>
          {o.reason && <span className="faint paper-reason">{o.reason}</span>}
        </div>;
      })}
      {decisions.map(d => <div className="paper-log-line" key={`dec-${d.symbol}`}>
        <Tag tone={d.status === 'skipped' ? 'amber' : undefined}>{d.status === 'skipped' ? '跳过' : '保持持仓'}</Tag>
        <span className="mono paper-sym">{d.symbol}</span>
        <span className="muted paper-reason">{d.reason}</span>
      </div>)}
      {!totalOrders && !decisions.length && <div className="paper-log-empty">什么都不做 · 无委托</div>}
    </div>
    {totalOrders > LOG_PREVIEW_ITEMS && <button type="button" className="link paper-log-more" onClick={onToggleExpand}>
      {expanded ? '收起委托明细' : `展开全部 ${totalOrders} 条委托（还有 ${hiddenCount} 条 · ${summary.text}）`}
    </button>}
  </div>;
}

export default function Paper() {
  const report = useOperation<PaperReport>('apple:paper', 'paper.report', {}, true, true, {fresh: 30_000});
  const [tabOverride, setTabOverride] = useState<BlotterTab | null>(null);
  const [logFilter, setLogFilter] = useState<LogFilter>('all');
  const [query, setQuery] = useState('');
  const [expandedKeys, setExpandedKeys] = useState<Record<string, boolean>>({});
  const [visibleDays, setVisibleDays] = useState(LOG_PAGE_DAYS);
  const [visibleLedger, setVisibleLedger] = useState(LEDGER_PAGE_ROWS);

  useEffect(() => {
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    const poll = async () => {
      try { if (!document.hidden) await report.invoke(); }
      finally { if (active) timer = setTimeout(poll, 30_000); }
    };
    timer = setTimeout(poll, 30_000);
    return () => { active = false; clearTimeout(timer); };
  }, [report.invoke]);

  const value = report.value;
  const rows = value?.rows ?? [];
  const hasRows = rows.length > 0;
  const session = value?.session ?? null;
  const live = value?.live ?? null;
  const plan = value?.plan ?? null;

  const chartPoints = useMemo(() => {
    const pts = rows.map(r => ({at: r.at, equity: r.equity}));
    if (live && hasRows && live.at > rows[rows.length - 1].at) {
      pts.push({at: live.at, equity: live.equity});
    }
    return pts;
  }, [rows, live, hasRows]);

  const start = hasRows ? rows[0].at : undefined;
  const end = hasRows ? rows[rows.length - 1].at : undefined;

  const series = [
    useOperation<BenchmarkSeries>('apple:paper:nasdaq', 'research.benchmark',
      {id: 'nasdaq_composite', start, end}, rows.length > 1, true, {fresh: 300_000}),
    useOperation<BenchmarkSeries>('apple:paper:hs300', 'research.benchmark',
      {id: 'hs300', start, end}, rows.length > 1, true, {fresh: 300_000}),
    useOperation<BenchmarkSeries>('apple:paper:sse', 'research.benchmark',
      {id: 'sse_composite', start, end}, rows.length > 1, true, {fresh: 300_000}),
    useOperation<BenchmarkSeries>('apple:paper:chinext', 'research.benchmark',
      {id: 'chinext', start, end}, rows.length > 1, true, {fresh: 300_000}),
  ];

  const option = useMemo<any>(() => {
    if (!chartPoints.length) return null;
    const dates = chartPoints.map(row => day(row.at));
    const lines: Record<string, unknown>[] = [{
      name: '方法', type: 'line', data: normalized(chartPoints), showSymbol: chartPoints.length <= 5,
      symbolSize: 5,
      lineStyle: {width: 2.2, color: '#1d1d1f'}, itemStyle: {color: '#1d1d1f'},
      areaStyle: {
        color: {
          type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
          colorStops: [{offset: 0, color: 'rgba(29,29,31,0.07)'}, {offset: 1, color: 'rgba(29,29,31,0)'}],
        },
      },
      z: 5,
    }];
    const byDate = new Map(dates.map((date, index) => [date, index]));
    for (const [index, item] of BENCHMARKS.entries()) {
      const points = series[index].value?.points ?? [];
      if (!points.length) continue;
      const base = points[0].close;
      const values: (number | null)[] = new Array(dates.length).fill(null);
      for (const point of points) {
        const slot = byDate.get(day(point.at));
        if (slot !== undefined && base) values[slot] = point.close / base;
      }
      lines.push({
        name: item.name, type: 'line', data: values, showSymbol: false, connectNulls: true,
        lineStyle: {width: 1.25, color: item.color}, itemStyle: {color: item.color}, z: 3,
      });
    }
    return {
      backgroundColor: 'transparent', animation: false,
      grid: {left: 48, right: 14, top: 32, bottom: 26},
      legend: {top: 0, left: 0, itemWidth: 10, itemHeight: 2, textStyle: {color: '#6e6e73', fontSize: 11}},
      tooltip: {
        trigger: 'axis' as const, backgroundColor: 'rgba(255,255,255,0.94)', borderColor: '#e8e8ed',
        textStyle: {color: '#1d1d1f', fontSize: 12},
        extraCssText: 'box-shadow:0 8px 24px rgba(0,0,0,0.08);border-radius:10px;backdrop-filter:blur(12px);',
        valueFormatter: (raw: unknown) => (typeof raw === 'number' ? `${(raw * 100 - 100).toFixed(2)}%` : '—'),
      },
      xAxis: {type: 'category' as const, data: dates, axisLine: {lineStyle: {color: '#e8e8ed'}},
        axisTick: {show: false}, axisLabel: {color: MUTED, fontSize: 10}},
      yAxis: {scale: true, axisLine: {show: false}, axisTick: {show: false},
        splitLine: {lineStyle: {color: '#f0f0f4', type: 'dashed'}}, axisLabel: {color: MUTED, fontSize: 10,
          formatter: (raw: number) => `${((raw - 1) * 100).toFixed(0)}%`}},
      series: lines,
    };
  }, [chartPoints, series]);

  const activePositions = live?.positions ?? session?.positions ?? value?.today?.positions ?? {};
  const cash = live?.cash ?? session?.cash ?? value?.today?.cash ?? null;
  const equity = live?.equity ?? value?.today?.equity ?? null;
  const change = live ? live.change : (value?.change ?? null);
  const changePct = live ? live.change_pct : (value?.change_pct ?? null);
  const sinceStartPct = live ? live.since_start_pct : (value?.since_start_pct ?? null);
  const pnlTone = change === null || change === 0 ? undefined : change > 0 ? 'up' : 'down';
  const totalTone = sinceStartPct === null || sinceStartPct === 0 ? undefined : sinceStartPct > 0 ? 'up' : 'down';
  const asOf = end ? day(end) : null;
  const liveMarks = live?.marks ?? null;

  const held = useMemo(() => {
    const entries = Object.entries(activePositions).filter(([, shares]) => shares > 0);
    if (liveMarks) {
      return entries.sort((a, b) => (liveMarks[b[0]]?.pnl ?? 0) - (liveMarks[a[0]]?.pnl ?? 0) || a[0].localeCompare(b[0]));
    }
    return entries.sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
  }, [activePositions, liveMarks]);

  const tab: BlotterTab = tabOverride ?? (session && held.length > 0 && !plan?.orders.length ? 'positions' : 'orders');

  const exposure = equity && cash !== null && equity > 0 ? Math.max(0, Math.min(1, (equity - cash) / equity)) : null;
  const planWeights = plan?.target?.weights ?? null;
  const nextExposure = useMemo(() => targetExposure(plan), [plan]);
  const nextSummary = plan ? planSummary(plan) : null;
  const sessionTrades = session?.trades ?? [];
  const sessionCancelled = session?.cancelled ?? [];

  const orderBySymbol = useMemo(() => {
    const map = new Map<string, PaperOrder>();
    for (const o of plan?.orders ?? []) map.set(o.symbol, o);
    return map;
  }, [plan]);

  const reversedRows = useMemo(() => {
    const list: {row: PaperRow; prevEquity: number | null; dayDelta: number | null; dayPct: number | null}[] = [];
    for (let i = rows.length - 1; i >= 0; i--) {
      const row = rows[i];
      const prev = i > 0 ? rows[i - 1].equity : null;
      const dayDelta = prev !== null ? row.equity - prev : null;
      const dayPct = prev !== null && prev > 0 ? (row.equity - prev) / prev : null;
      list.push({row, prevEquity: prev, dayDelta, dayPct});
    }
    return list;
  }, [rows]);

  const trimmedQuery = query.trim().toLowerCase();
  const filteredOrders = useMemo(() => {
    const list = plan?.orders ?? [];
    if (!trimmedQuery) return list;
    return list.filter(o => o.symbol.toLowerCase().includes(trimmedQuery) || (o.reason ?? '').toLowerCase().includes(trimmedQuery));
  }, [plan, trimmedQuery]);

  const filteredHeld = useMemo(() => {
    if (!trimmedQuery) return held;
    return held.filter(([sym]) => {
      const nm = (liveMarks?.[sym]?.name ?? '').toLowerCase();
      return sym.toLowerCase().includes(trimmedQuery) || nm.includes(trimmedQuery);
    });
  }, [held, liveMarks, trimmedQuery]);

  const filteredLogDays = useMemo(() => {
    if (logFilter === 'trades') {
      return reversedRows.filter(({row}) => (row.trades?.length ?? 0) > 0 || (row.cancelled?.length ?? 0) > 0);
    }
    if (logFilter === 'plans') {
      return reversedRows.filter(({row}) => Boolean(row.executed_plan));
    }
    return reversedRows;
  }, [reversedRows, logFilter]);

  const toggleExpand = (key: string) => setExpandedKeys(prev => ({...prev, [key]: !prev[key]}));

  const strategyLabel = value?.strategy ? value.strategy.split('.').pop() : value?.config?.replace(/\.json$/i, '');
  const subtitleParts = [
    strategyLabel,
    value?.paper_start ? `${day(value.paper_start)} 开户` : null,
    hasRows ? `已运行 ${rows.length} 个交易日` : null,
  ].filter(Boolean);

  const jobStatus = value?.job?.status;
  const phaseLabel = live?.phase === 'lunch' ? '午间休市' : live?.phase === 'post_close' ? '已收盘待终算' : '盘中实时';
  const quoteClock = live?.quote_at ? formatStamp(live.quote_at).slice(11, 19) : null;
  const showSearch = (tab === 'orders' && (plan?.orders.length ?? 0) > 8) || (tab === 'positions' && held.length > 8);

  return <div className="paper-shell" data-od-id="paper-page">
    <PageHead
      eyebrow="实盘"
      title="模拟实盘"
      subtitle={subtitleParts.length ? subtitleParts.join(' · ') : '冻结策略每日实盘跟踪'}
      actions={<>
        {live && <span className="paper-job-pill"><Lamp level="ok" active={live.phase === 'trading'}/>{phaseLabel}{quoteClock ? ` · ${quoteClock}` : ''}</span>}
        {jobStatus === 'running' && <span className="paper-job-pill"><Lamp level="ok" active/>正在更新账户与决策</span>}
        {jobStatus === 'failed' && <Tag tone="red">决策更新失败</Tag>}
        {asOf && !live && <span className="faint num" style={{fontSize: 12}}>最新结算 {asOf}</span>}
        <button type="button" className="btn sm" disabled={report.status === 'pending'} onClick={() => void report.invoke()}>刷新</button>
      </>}
    />

    {value?.job?.status === 'failed' && <Notice tone="error">决策更新失败 · {value.job.error}</Notice>}
    {report.error && <Card title="账本读取失败" extra={<button type="button" className="btn sm" onClick={() => void report.invoke()}>重试</button>}>
      <Empty>{report.error}</Empty>
    </Card>}
    {!value && !report.error && <Card title="模拟账户"><Empty busy>正在读取账本</Empty></Card>}
    {value && !hasRows && !report.error && <Card title="账本还是空的">
      <Empty>运行一次 lianghua --paper 冻结配置.json 写入第一天。</Empty>
    </Card>}

    {hasRows && <>
      {/* Top KPI summary bar: fixed height, instant visual hierarchy */}
      <section className="paper-kpis" aria-label="账户概览">
        <div className="card paper-kpi">
          <div className="paper-kpi-head">
            <span className="paper-kpi-label">{live ? `${live.at} · 盘中盈亏` : `${asOf} · 当日盈亏`}</span>
            {changePct !== null && <Tag tone={pnlTone === 'up' ? 'red' : pnlTone === 'down' ? 'green' : undefined}>{signedPct(changePct)}</Tag>}
          </div>
          <div className={`paper-kpi-val num${pnlTone ? ' ' + pnlTone : ''}`}>{signedMoney(change)}</div>
          <div className="paper-kpi-foot">
            {live && value?.today ? `较 ${asOf} 收盘 ${money(value.today.equity)}`
              : value?.previous ? `较 ${day(value.previous.at)} ${money(value.previous.equity)}` : '开户首日'}
          </div>
        </div>

        <div className="card paper-kpi">
          <div className="paper-kpi-head">
            <span className="paper-kpi-label">{live ? '实时总权益' : '总权益'}</span>
            {sinceStartPct !== null && <Tag tone={totalTone === 'up' ? 'red' : totalTone === 'down' ? 'green' : undefined}>累计 {signedPct(sinceStartPct)}</Tag>}
          </div>
          <div className="paper-kpi-val num">{money(equity)}</div>
          <div className="paper-kpi-foot">
            {value?.initial_cash ? `初始资金 ${money(value.initial_cash)}` : `已运行 ${rows.length} 日`}
          </div>
        </div>

        <div className="card paper-kpi">
          <div className="paper-kpi-head">
            <span className="paper-kpi-label">持仓与现金</span>
            {exposure !== null && <span className="faint num" style={{fontSize: 11}}>仓位 {percent(exposure)}</span>}
          </div>
          <div className="paper-kpi-val num">持仓 {held.length} 只</div>
          <div className="paper-kpi-foot">
            <span>现金 {money(cash)}</span>
            {exposure !== null && <span className="paper-bar" aria-hidden="true"><span style={{width: `${Math.round(exposure * 100)}%`}}/></span>}
          </div>
        </div>

        <div className="card paper-kpi">
          <div className="paper-kpi-head">
            <span className="paper-kpi-label">{session && !plan ? '今日开盘执行' : '下日委托'}</span>
            <span className="faint mono" style={{fontSize: 11}}>{session && !plan ? session.at : (plan?.next_session ?? '')}</span>
          </div>
          <div className="paper-kpi-val num">
            {session && !plan ? tradeSummary(sessionTrades)
              : !plan ? '等待策略决策' : nextSummary!.text}
          </div>
          <div className="paper-kpi-foot">
            {session && !plan ? `开盘已成交 · 15:00 收盘后终算`
              : !plan ? '收盘后自动生成'
              : nextExposure !== null ? `目标敞口 ${percent(nextExposure)} · ${plan.orders.length} 笔`
              : plan.orders.length ? `共 ${plan.orders.length} 笔委托` : '空仓观望 · 无委托'}
          </div>
        </div>
      </section>

      {/* Main bounded two-column cockpit: left chart+blotter, right timeline rail */}
      <div className="paper-grid">
        <div className="paper-left">
          <Card
            className="paper-chart-card"
            title="方法 vs 基准"
            hint={chartPoints.length > 1 ? `累计收益率 · ${day(chartPoints[0].at)} 起${live ? '（含盘中实时）' : ''}` : undefined}
          >
            <div className="paper-chart-body">
              {chartPoints.length > 1 && option
                ? <Chart option={option} style={{height: '100%', width: '100%'}} notMerge/>
                : <Empty>第二个交易日起才有曲线。</Empty>}
            </div>
          </Card>

          <Card
            className="paper-blotter-card"
            flush
            title="账户明细"
            extra={<div className="inline">
              {showSearch && <input
                type="search"
                className="input paper-search"
                value={query}
                onChange={e => setQuery(e.target.value)}
                placeholder="筛选代码…"
                aria-label="筛选证券代码"
              />}
              <Segmented
                label="账户明细视图"
                value={tab}
                onChange={next => { setTabOverride(next); setQuery(''); }}
                options={[
                  {value: 'orders', label: `下日委托 (${plan?.orders.length ?? 0})`},
                  {value: 'positions', label: `当前持仓 (${held.length})`},
                  {value: 'ledger', label: `历史净值 (${rows.length})`},
                ]}
              />
            </div>}
          >
            <div className="paper-scroll">
              {tab === 'orders' && (
                session && !plan ? <Empty>{`${session.at} 开盘委托已执行 · 15:00 收盘后生成下一交易日计划`}</Empty>
                  : !plan ? <Empty>等待策略决策</Empty>
                  : !plan.orders.length && !(plan.decisions?.length)
                    ? <Empty>适用交易日 {plan.next_session} · 什么都不做 · 无委托</Empty>
                    : <table className="tbl paper-tbl">
                        <thead><tr>
                          <th>方向</th>
                          <th>代码</th>
                          <th className="right">委托股数</th>
                          {planWeights && <th className="right">目标权重</th>}
                          <th>依据</th>
                        </tr></thead>
                        <tbody>
                          {filteredOrders.map((o, i) => {
                            const isBuy = o.side.toLowerCase() === 'buy';
                            const w = planWeights?.[o.symbol];
                            return <tr key={`${o.symbol}-${i}`}>
                              <td><Tag tone={isBuy ? 'red' : 'green'}>{isBuy ? '准备买入' : '准备卖出'}</Tag></td>
                              <td className="mono">{o.symbol}</td>
                              <td className="right num">{o.shares.toLocaleString('zh-CN')} 股</td>
                              {planWeights && <td className="right num muted">{w !== undefined ? percent(w) : '—'}</td>}
                              <td className="muted">{o.reason ?? '—'}</td>
                            </tr>;
                          })}
                          {plan.decisions?.map(d => <tr key={`d-${d.symbol}`}>
                            <td><Tag tone={d.status === 'skipped' ? 'amber' : undefined}>{d.status === 'skipped' ? '跳过' : '保持持仓'}</Tag></td>
                            <td className="mono">{d.symbol}</td>
                            <td className="right num faint">—</td>
                            {planWeights && <td className="right num faint">—</td>}
                            <td className="muted">{d.reason}</td>
                          </tr>)}
                          {!filteredOrders.length && !(plan.decisions?.length) && <tr>
                            <td colSpan={planWeights ? 5 : 4} className="muted" style={{textAlign: 'center', padding: 20}}>无匹配委托</td>
                          </tr>}
                        </tbody>
                      </table>
              )}

              {tab === 'positions' && (
                !held.length ? <Empty>当前空仓 · 现金 {money(cash)}</Empty>
                  : liveMarks
                    ? <table className="tbl paper-tbl">
                        <thead><tr>
                          <th>证券</th>
                          <th className="right">持仓</th>
                          <th className="right">成本价</th>
                          <th className="right">最新价</th>
                          <th className="right">市值</th>
                          <th className="right">实时盈亏</th>
                        </tr></thead>
                        <tbody>
                          {filteredHeld.map(([symbol, shares]) => {
                            const m = liveMarks[symbol];
                            const tone = !m || m.pnl === 0 ? '' : m.pnl > 0 ? ' up' : ' down';
                            return <tr key={symbol}>
                              <td>
                                <span style={{fontWeight: 550}}>{m?.name || symbol}</span>
                                {m?.name && <span className="mono faint" style={{marginLeft: 6}}>{symbol}</span>}
                              </td>
                              <td className="right num">{shares.toLocaleString('zh-CN')} 股</td>
                              <td className="right num muted">{m ? `¥${m.cost.toFixed(2)}` : '—'}</td>
                              <td className="right num">{m ? `¥${m.price.toFixed(2)}` : '—'}</td>
                              <td className="right num muted">{m ? money(m.market_value) : '—'}</td>
                              <td className={`right num${tone}`}>
                                {m ? `${signedMoney(m.pnl)} (${signedPct(m.pnl_pct)})` : '—'}
                              </td>
                            </tr>;
                          })}
                          {!filteredHeld.length && <tr>
                            <td colSpan={6} className="muted" style={{textAlign: 'center', padding: 20}}>无匹配持仓</td>
                          </tr>}
                        </tbody>
                      </table>
                    : <table className="tbl paper-tbl">
                        <thead><tr>
                          <th>代码</th>
                          <th className="right">持仓股数</th>
                          {planWeights && <th className="right">目标权重</th>}
                          <th className="right">下日计划</th>
                        </tr></thead>
                        <tbody>
                          {filteredHeld.map(([symbol, shares]) => {
                            const nextOrder = orderBySymbol.get(symbol);
                            const w = planWeights?.[symbol];
                            return <tr key={symbol}>
                              <td className="mono">{symbol}</td>
                              <td className="right num">{shares.toLocaleString('zh-CN')} 股</td>
                              {planWeights && <td className="right num muted">{w !== undefined ? percent(w) : '—'}</td>}
                              <td className="right">
                                {nextOrder
                                  ? <Tag tone={nextOrder.side.toLowerCase() === 'buy' ? 'red' : 'green'}>
                                      {nextOrder.side.toLowerCase() === 'buy' ? '加仓' : '卖出'} {nextOrder.shares.toLocaleString('zh-CN')}
                                    </Tag>
                                  : <span className="faint">持有</span>}
                              </td>
                            </tr>;
                          })}
                          {!filteredHeld.length && <tr>
                            <td colSpan={planWeights ? 4 : 3} className="muted" style={{textAlign: 'center', padding: 20}}>无匹配持仓</td>
                          </tr>}
                        </tbody>
                      </table>
              )}

              {tab === 'ledger' && (
                <>
                  <table className="tbl paper-tbl">
                    <thead><tr>
                      <th>交易日</th>
                      <th className="right">总权益</th>
                      <th className="right">当日涨跌</th>
                      <th className="right">现金</th>
                      <th className="right">持仓</th>
                      <th className="right">成交</th>
                    </tr></thead>
                    <tbody>
                      {live && hasRows && live.at > rows[rows.length - 1].at && <tr className="paper-live-row">
                        <td><span className="mono">{live.at}</span> <Tag tone="green">盘中</Tag></td>
                        <td className="right num">{money(live.equity)}</td>
                        <td className={`right num${pnlTone ? ' ' + pnlTone : ''}`}>{signedPct(live.change_pct)}</td>
                        <td className="right num muted">{money(live.cash)}</td>
                        <td className="right num muted">{Object.keys(live.positions).length} 只</td>
                        <td className="right num muted">{sessionTrades.length ? `${sessionTrades.length} 笔` : '—'}</td>
                      </tr>}
                      {reversedRows.slice(0, visibleLedger).map(({row, dayDelta, dayPct}) => {
                        const tone = dayDelta === null || dayDelta === 0 ? '' : dayDelta > 0 ? ' up' : ' down';
                        const posCount = Object.keys(row.positions ?? {}).length;
                        const tradeCount = row.trades?.length ?? 0;
                        return <tr key={row.at}>
                          <td className="mono">{row.at}</td>
                          <td className="right num">{money(row.equity)}</td>
                          <td className={`right num${tone}`}>{dayPct === null ? '—' : signedPct(dayPct)}</td>
                          <td className="right num muted">{money(row.cash)}</td>
                          <td className="right num muted">{posCount} 只</td>
                          <td className="right num muted">{tradeCount ? `${tradeCount} 笔` : '—'}</td>
                        </tr>;
                      })}
                    </tbody>
                  </table>
                  {reversedRows.length > visibleLedger && <div className="paper-load-more">
                    <button type="button" className="btn sm" onClick={() => setVisibleLedger(n => n + LEDGER_PAGE_ROWS)}>
                      {`加载更早净值（还有 ${reversedRows.length - visibleLedger} 天）`}
                    </button>
                  </div>}
                </>
              )}
            </div>
          </Card>
        </div>

        {/* Right full-height timeline rail: bounded scroll, never stretches page */}
        <Card
          className="paper-log-card"
          flush
          title="决策日志"
          extra={<Segmented
            label="日志筛选"
            value={logFilter}
            onChange={setLogFilter}
            options={[
              {value: 'all', label: '全部'},
              {value: 'trades', label: '成交'},
              {value: 'plans', label: '计划'},
            ]}
          />}
        >
          <div className="paper-log-body" role="log" aria-label="决策与成交日志">
            {session && (
              <article className="paper-log-entry is-live">
                <div className="paper-log-head">
                  <div className="paper-log-title">
                    <Tag tone="green">开盘已成交</Tag>
                    <time className="mono paper-log-day">{session.at}</time>
                  </div>
                  <div className="paper-log-eq num">
                    <span>{money(live?.equity ?? session.cash)}</span>
                    {live && live.change_pct !== null && <span className={`paper-log-pct${pnlTone ? ' ' + pnlTone : ''}`}>{signedPct(live.change_pct)}</span>}
                  </div>
                </div>
                {logFilter !== 'plans' && <div className="paper-log-items">
                  {(expandedKeys['live-trades'] ? sessionTrades : sessionTrades.slice(0, LOG_PREVIEW_ITEMS)).map((t, i) => {
                    const isBuy = t.side.toLowerCase() === 'buy';
                    return <div className="paper-log-line" key={`lt-${i}`}>
                      <Tag tone={isBuy ? 'red' : 'green'}>{isBuy ? '买入' : '卖出'}</Tag>
                      <span className="mono paper-sym">{t.symbol}</span>
                      <span className="num">{t.shares.toLocaleString('zh-CN')} 股 × ¥{t.price}</span>
                      <span className="muted num">成交额 ¥{t.gross_amount.toLocaleString('zh-CN', {maximumFractionDigits: 0})}</span>
                    </div>;
                  })}
                  {sessionTrades.length > LOG_PREVIEW_ITEMS && <button type="button" className="link paper-log-more" onClick={() => toggleExpand('live-trades')}>
                    {expandedKeys['live-trades'] ? '收起成交明细' : `展开全部 ${sessionTrades.length} 笔成交`}
                  </button>}
                  {sessionCancelled.map((o, i) => <div className="paper-log-line" key={`lcx-${i}`}>
                    <Tag tone="amber">{o.side === 'buy' ? '撤销买单' : '撤销卖单'}</Tag>
                    <span className="mono paper-sym">{o.symbol}</span>
                    <span className="num">剩余 {o.shares.toLocaleString('zh-CN')} 股</span>
                    {o.reason && <span className="faint paper-reason">{o.reason}</span>}
                  </div>)}
                  {!sessionTrades.length && <div className="paper-log-empty">开盘无委托成交 · 实时盯市中</div>}
                </div>}
                {session.executed_plan && logFilter !== 'trades' && (
                  <details className="paper-log-sub">
                    <summary>已执行计划 · 适用 {session.executed_plan.next_session} · {planSummary(session.executed_plan).text}</summary>
                    <div className="paper-log-exec">
                      <PlanTimelineBlock
                        plan={session.executed_plan}
                        badge="已执行"
                        expanded={!!expandedKeys['live-plan']}
                        onToggleExpand={() => toggleExpand('live-plan')}
                      />
                    </div>
                  </details>
                )}
              </article>
            )}

            {(logFilter === 'all' || logFilter === 'plans') && (
              plan
                ? <PlanTimelineBlock
                    plan={plan}
                    badge="待执行"
                    accent
                    expanded={!!expandedKeys['pending']}
                    onToggleExpand={() => toggleExpand('pending')}
                  />
                : !session && <div className="paper-log-entry is-pending">
                    <div className="paper-log-empty">等待策略决策</div>
                  </div>
            )}

            {filteredLogDays.slice(0, visibleDays).map(({row, dayDelta, dayPct}, index) => {
              const trades = row.trades ?? [];
              const cancelled = row.cancelled ?? [];
              const tradeKey = `t:${row.at}`;
              const tradeExpanded = !!expandedKeys[tradeKey];
              const shownTrades = tradeExpanded ? trades : trades.slice(0, LOG_PREVIEW_ITEMS);
              const execKey = `p:${row.at}`;
              const tone = dayDelta === null || dayDelta === 0 ? '' : dayDelta > 0 ? ' up' : ' down';

              return <article className="paper-log-entry" key={row.at}>
                <div className="paper-log-head">
                  <div className="paper-log-title">
                    <time className="mono paper-log-day">{row.at}</time>
                    <span className="muted">账户结算</span>
                  </div>
                  <div className="paper-log-eq num">
                    <span>{money(row.equity)}</span>
                    {dayPct !== null && <span className={`paper-log-pct${tone}`}>{signedPct(dayPct)}</span>}
                  </div>
                </div>

                {logFilter !== 'plans' && <div className="paper-log-items">
                  {shownTrades.map((t, i) => {
                    const isBuy = t.side.toLowerCase() === 'buy';
                    return <div className="paper-log-line" key={`tr-${i}`}>
                      <Tag tone={isBuy ? 'red' : 'green'}>{isBuy ? '买入' : '卖出'}</Tag>
                      <span className="mono paper-sym">{t.symbol}</span>
                      <span className="num">{t.shares.toLocaleString('zh-CN')} 股 × ¥{t.price}</span>
                      <span className="muted num">成交额 ¥{t.gross_amount.toLocaleString('zh-CN')}</span>
                    </div>;
                  })}
                  {trades.length > LOG_PREVIEW_ITEMS && <button type="button" className="link paper-log-more" onClick={() => toggleExpand(tradeKey)}>
                    {tradeExpanded ? '收起成交明细' : `展开全部 ${trades.length} 笔成交`}
                  </button>}
                  {cancelled.map((o, i) => <div className="paper-log-line" key={`cx-${i}`}>
                    <Tag tone="amber">{o.side === 'buy' ? '撤销买单' : '撤销卖单'}</Tag>
                    <span className="mono paper-sym">{o.symbol}</span>
                    <span className="num">剩余 {o.shares.toLocaleString('zh-CN')} 股</span>
                    {o.reason && <span className="faint paper-reason">{o.reason}</span>}
                  </div>)}
                  {!trades.length && <div className="paper-log-empty">没有成交</div>}
                </div>}

                {row.executed_plan && logFilter !== 'trades' && (
                  index === 0 || logFilter === 'plans'
                    ? <div className="paper-log-exec">
                        <PlanTimelineBlock
                          plan={row.executed_plan}
                          badge="已执行计划"
                          expanded={!!expandedKeys[execKey]}
                          onToggleExpand={() => toggleExpand(execKey)}
                        />
                      </div>
                    : <details className="paper-log-sub">
                        <summary>已执行计划 · 适用 {row.executed_plan.next_session} · {planSummary(row.executed_plan).text}</summary>
                        <div className="paper-log-exec">
                          <PlanTimelineBlock
                            plan={row.executed_plan}
                            badge="已执行"
                            expanded={!!expandedKeys[execKey]}
                            onToggleExpand={() => toggleExpand(execKey)}
                          />
                        </div>
                      </details>
                )}
              </article>;
            })}

            {!filteredLogDays.length && !session && logFilter === 'trades' && <Empty>暂无成交或撤单记录</Empty>}

            {filteredLogDays.length > visibleDays && <div className="paper-load-more">
              <button type="button" className="btn sm" onClick={() => setVisibleDays(n => n + LOG_PAGE_DAYS)}>
                {`加载更早记录（还有 ${filteredLogDays.length - visibleDays} 天）`}
              </button>
            </div>}
          </div>
        </Card>
      </div>
    </>}
  </div>;
}
