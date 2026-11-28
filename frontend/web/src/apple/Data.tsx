import {useState} from 'react';
import type {ReactNode} from 'react';
import type {Source} from '@display/research/port';
import {useOperation} from '../interaction/model';
import {useConsole} from './console';
import type {ConsoleModule} from './console';
import {DEFAULT_LIST, go} from '../app/router';
import {errorMessage, number, text} from '../shared/format';
import {Card, Notice, PageHead} from './ui';
import {firstError} from './summary';

const MARKET = '沪深';

function freshness(at: number | undefined): string {
  if (!at) return '等待状态推送';
  const seconds = Math.max(0, Math.round(Date.now() / 1000 - at));
  // This clock measures the stream, not the data behind each card. Saying
  // "just updated" every second hid a stalled read entirely, so name what it
  // actually measures and call out a stream that has gone quiet.
  if (seconds < 5) return '状态流正常';
  if (seconds < 30) return `${seconds} 秒前收到状态`;
  return `状态流已中断 ${seconds} 秒`;
}

// A log needs the time of day, not just the date: two events on the same day
// must still read in order. Keep the ISO string intact for `<time datetime>`.
function stamp(value: string | null): string {
  if (!value) return '--:--:--';
  const match = /T(\d{2}:\d{2}:\d{2})/.exec(value);
  const date = value.slice(5, 10);
  return match ? `${date} ${match[1]}` : value.slice(0, 19);
}

function factValue(value: string | number | null): string {
  if (value === null || value === undefined) return '—';
  // The console sends counts as numbers and instants as strings. Treating a
  // number as an epoch here would turn "1202 attempts" into 1970.
  if (typeof value === 'number' && Number.isFinite(value)) return number(value, 0);
  return text(value) ?? '—';
}

function Lamp({level, active, queued}: {
  level: ConsoleModule['level']; active?: boolean; queued?: boolean;
}) {
  return <span className={`lamp ${level}${active ? ' active' : queued ? ' queued' : ''}`} aria-label={
    level === 'ok' ? '正常' : level === 'warn' ? '注意' : level === 'error' ? '异常' : '空闲'
  } />;
}

const DRILLDOWN: Record<string, () => void> = {
  collection: () => go({name: 'market'}),
  research: () => go({name: 'strategies', list: DEFAULT_LIST}),
  radar: () => go({name: 'radar'}),
};

/** One log feed for the whole console. Events are history, not card property. */
function LogPanel({events}: {events: ConsoleModule['events']}) {
  // No visible title: the page already says this is the control room, and a
  // single log region has nothing to distinguish it from. The ARIA name stays
  // for assistive tech; the scroll container stays inside the card.
  return <Card className="log-rail-card">
    <div className="module-events log-rail" role="log" aria-label="系统日志">
      {events.length === 0 ? <div className="muted">暂无已完成事件</div> : events.map((event, index) =>
        <div className="event-row" key={`${event.at}-${index}`}>
          <time className="event-time" dateTime={event.at ?? undefined}>{stamp(event.at)}</time>
          <span className={`event-dot ${event.level}`} aria-hidden="true" />
          <span className={`event-line ${event.level}`} title={event.detail}>{event.detail}</span>
        </div>)}
    </div>
  </Card>;
}

function ModuleCard({item, onRefresh, busy, controls}: {
  item: ConsoleModule;
  onRefresh: () => void;
  busy: boolean;
  controls?: ReactNode;
}) {
  const open = DRILLDOWN[item.key];
  // Work in flight is a task reading, never a log entry. A healthy but idle
  // card stays still; only a live task or the stream itself breathes.
  const active = (item.tasks?.length ?? 0) > 0;
  const queued = !active && item.facts.some(fact => fact.label === '排队等待'
    && Number.parseInt(String(fact.value), 10) > 0);
  return <Card title={item.label}
    extra={<span className="inline">
      {open && <button className="btn sm" type="button" aria-label={`进入${item.label}`}
        onClick={open}>进入</button>}
      <button className="btn sm" type="button" disabled={busy}
        aria-label={`刷新${item.label}`} onClick={onRefresh}>刷新</button>
    </span>}
    hint={item.detail}>
    <div className="module-summary"><Lamp level={item.level} active={active} queued={queued} /> {item.summary}</div>
    {controls}
    {item.facts.length > 0 && <div className="module-facts">
      {item.facts.map(fact => <div key={fact.label}
        className={`module-fact${fact.detail ? ' has-detail' : ''}`}
        title={fact.detail}
        tabIndex={fact.detail ? 0 : undefined}
        aria-label={fact.detail ? `${fact.label} ${factValue(fact.value)}，${fact.detail}` : undefined}>
        <span className="lb">{fact.label}</span>
        {/* A changed key remounts just this value, so the one-shot highlight
            marks a new fact rather than repainting every fact every second. */}
        <span key={`${fact.label}:${fact.value}`} className="num">{factValue(fact.value)}</span>
      </div>)}
    </div>}
    {item.tasks && item.tasks.length > 0 && <div className="module-tasks">
      {item.tasks.map(task => {
        const measured = task.total > 0;
        const ratio = measured ? Math.min(1, task.done / task.total) : 0;
        const pct = Math.round(ratio * 100);
        // Rounding to whole percent turns 0.5% into 0% and makes a live job
        // look stopped. Keep one decimal while the ratio is under one percent.
        const pctLabel = measured
          ? ratio > 0 && ratio < 0.01 ? `${(ratio * 100).toFixed(1)}%` : `${pct}%`
          : '';
        return <div className="task-row" key={task.label}>
          <div className="task-head">
            <span className="task-label" title={task.id ? `${task.label} · ${task.id}` : task.label}>{task.label}</span>
            <span className="task-count">
              {measured ? `${task.done}/${task.total} · ${pctLabel}` : '进行中'}
              {!!task.records && <span className="task-written"> · 已补 {task.records.toLocaleString()} 行</span>}
            </span>
          </div>
          {/* One reading, one bar. total=0 is indeterminate: omit aria-valuenow
              rather than claiming a false 0% for work we cannot measure. A tiny
              but real ratio still gets a visible stop; CSS owns the floor. */}
          <div className={`task-track${measured ? '' : ' indeterminate'}`}
            role="progressbar" aria-label={`${task.label} 采集进度`}
            aria-valuemin={0} aria-valuemax={measured ? task.total : undefined}
            aria-valuenow={measured ? task.done : undefined}
            aria-valuetext={measured ? `已处理 ${task.done}，共 ${task.total}，${pctLabel}` : undefined}>
            <span style={measured ? {width: `max(6px, ${pct}%)`} : undefined} />
          </div>
        </div>;
      })}
    </div>}
  </Card>;
}

export default function Data() {
  const [codes, setCodes] = useState('');
  const [selector, setSelector] = useState('沪深:status');
  const [command, setCommand] = useState<'status' | 'latest' | 'range' | 'check' | 'doctor'>('status');
  const [diagnosticsOpen, setDiagnosticsOpen] = useState(false);

  // Source details belong to the diagnostic controls.
  const consoleState = useConsole();
  const sources = useOperation<unknown>('apple:data:sources', 'collection.sources', {}, diagnosticsOpen);
  const refresh = useOperation<unknown>('apple:system:refresh', 'system.console', {}, true, false);

  // Commands remain discrete writes. Nothing here is auto-invoked.
  const setAuto = useOperation('apple:data:setauto', 'collection.set_automatic', {}, true, false);
  const startJob = useOperation('apple:data:start', 'collection.start', {}, true, false);
  const stopJob = useOperation('apple:data:stop', 'collection.stop', {}, true, false);
  const sync = useOperation<unknown>('apple:data:sync', 'collection.sync', {}, true, false);
  const schedule = useOperation<unknown>('apple:data:schedule', 'collection.schedule', {}, true, false);
  const job = useOperation<unknown>('apple:data:job', 'collection.job', {}, true, false);
  const snapshot = useOperation<unknown>('apple:data:snapshot', 'collection.snapshot', {}, true, false);
  const evidence = useOperation<unknown>('apple:data:evidence', 'collection.evidence', {}, true, false);
  const merge = useOperation<unknown>('apple:data:merge', 'collection.merge', {}, true, false);
  const repair = useOperation<unknown>('apple:data:repair', 'collection.repair', {}, true, false);
  const inspect = useOperation<unknown>('apple:data:inspect', 'collection.inspect', {}, true, false);
  const doctor = useOperation<unknown>('apple:data:doctor', 'collection.doctor', {}, true, false);
  const run = useOperation<unknown>('apple:data:run', 'collection.run', {}, true, false);
  const cliCollect = useOperation<unknown>('apple:data:clicollect', 'cli.collect', {}, true, false);

  const state = consoleState.value;
  const busy = [refresh, setAuto, startJob, stopJob].some(item => item.status === 'pending');
  const error = firstError(sources.error, refresh.error, setAuto.error, startJob.error, stopJob.error);
  const sourceList: Source[] = (() => {
    const value = sources.value;
    if (Array.isArray(value)) return value as Source[];
    const items = (value as {items?: unknown} | undefined)?.items;
    return Array.isArray(items) ? items as Source[] : [];
  })();
  const selected = sourceList[0]?.id || '';
  const collection = state?.modules.find(item => item.key === 'collection');
  // History lives once, in the right-hand rail. Cards keep current readings.
  const logs = state?.modules.find(item => item.key === 'service')?.events ?? [];
  const facts = collection?.facts ?? [];
  const running = factValue(facts.find(fact => fact.label === '状态')?.value ?? null) === '运行中';
  const autoEnabled = facts.find(fact => fact.label === '自动续采')?.value === '已开启';
  // A switch belongs to the subsystem it changes, not to a second control panel.
  const controlsFor = (item: ConsoleModule) => item.key === 'collection' ? <div className="inline console-controls">
    <label className="check"><input type="checkbox" role="switch" aria-label="自动采集"
      checked={autoEnabled} disabled={busy}
      onChange={event => void setAuto.invoke({market: MARKET, enabled: event.target.checked})} />自动续采</label>
    <button className="btn sm" type="button" disabled={busy || running}
      onClick={() => void startJob.invoke({mode: 'auto'})}>启动采集</button>
    {running && <button className="btn sm" type="button" disabled={busy}
      onClick={() => void stopJob.invoke()}>停止</button>}
  </div> : undefined;

  const diagnostics = [
    {label: '同步来源', run: () => sync.invoke({id: selected, input: {}}), disabled: !selected},
    {label: '调度设置', run: () => schedule.invoke({id: selected, enabled: true, interval_seconds: 300, input: {}}), disabled: !selected},
    {label: '查询任务', run: () => job.invoke({id: selected}), disabled: !selected},
    {label: '读取快照', run: () => snapshot.invoke({id: selected, offset: 0}), disabled: !selected},
    {label: '审核证据', run: () => evidence.invoke({id: selected, index: 0}), disabled: !selected},
    {label: '试合并', run: () => merge.invoke({dryRun: true}), disabled: false},
    {label: '修复来源', run: () => repair.invoke({id: selected}), disabled: !selected},
    {label: '来源抽查', run: () => inspect.invoke({source_id: selected, codes: codes.split(/[\s,，]+/).filter(Boolean), start: '', end: ''}), disabled: !selected},
    {label: '来源诊断', run: () => doctor.invoke({source_id: selected, codes: codes.split(/[\s,，]+/).filter(Boolean), refresh: false}), disabled: !selected},
    {label: '采集命令', run: () => run.invoke({market: MARKET, command}), disabled: false},
    {label: 'CLI 采集', run: () => cliCollect.invoke({selector}), disabled: !selector.trim()},
  ];

  return <>
    <PageHead eyebrow="System" title="中控台"
      subtitle="模块只归纳自己的状态与问题；所有日志集中在右侧竖列，开关和命令只在明确操作后执行"
      actions={<span className="inline stream-status">
        <span className={`stream-dot ${state ? 'live' : consoleState.status}`} aria-hidden="true" />
        <span className="faint" style={{fontSize: 12}}
          title="这里显示的是状态推送的时间，各模块数据时间见日志行">
          {state ? freshness(state.at) : consoleState.status === 'retrying' ? '重连中' : '连接中'}
        </span>
      </span>} />

    {error && <Notice tone="error">{errorMessage(error)}</Notice>}

    <div className="console-layout">
      <div className="console-cards">
        {state ? state.modules.map(item => <ModuleCard key={item.key} item={item}
          busy={busy} controls={controlsFor(item)}
          onRefresh={() => void refresh.invoke({})} />) :
          <Card title="连接中"><div className="muted" style={{padding: '24px 0'}}>
            {consoleState.status === 'retrying' ? '状态连接中断，正在重连…' : '正在连接状态流…'}
          </div></Card>}
      </div>
      <LogPanel events={logs} />
    </div>

    <details className="adv console-adv" onToggle={event => setDiagnosticsOpen(event.currentTarget.open)}>
      <summary>诊断与采集命令（开发入口）</summary>
      <div className="adv-body">
        <div className="inline" style={{marginBottom: 14}}>
          <input className="input" aria-label="证券代码列表" placeholder="证券代码，逗号分隔" style={{width: 190}}
            value={codes} onChange={event => setCodes(event.target.value)} />
          <input className="input" aria-label="CLI 选择器" placeholder="沪深:status" style={{width: 170}}
            value={selector} onChange={event => setSelector(event.target.value)} />
          <select className="input" aria-label="采集命令" value={command}
            onChange={event => setCommand(event.target.value as typeof command)}>
            <option value="status">状态</option><option value="latest">续采</option>
            <option value="range">区间</option><option value="check">检查</option>
            <option value="doctor">诊断</option>
          </select>
        </div>
        <div className="ops-grid">
          {diagnostics.map(item => <div className="op-row" key={item.label}>
            <button className="btn sm" type="button" disabled={item.disabled || busy}
              onClick={() => void item.run()}>{item.label}</button>
          </div>)}
        </div>
        <div className="faint" style={{marginTop: 12, fontSize: 11}}>
          这些是排查入口，不参与实时监控；需要长期留存的结果请用 CLI。
        </div>
      </div>
    </details>
  </>;
}
