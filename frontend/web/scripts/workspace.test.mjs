import test from 'node:test';
import assert from 'node:assert/strict';
import {build} from '../../display/node_modules/esbuild/lib/main.js';
import {mkdtemp,writeFile,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join,resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
const dir=await mkdtemp(join(tmpdir(),'lianghua-components-'));
const out=join(dir,'fixture.mjs');
const bundle=await build({entryPoints:[resolve('scripts/workspace.fixture.jsx')],bundle:true,write:false,platform:'node',format:'esm',jsx:'transform',jsxFactory:'capture',jsxFragment:'Fragment',inject:[resolve('scripts/capture.jsx')],alias:{'@display':resolve('../display/src')},loader:{'.css':'empty'},mainFields:['module','main'],external:['node:*'],banner:{js:"import {createRequire} from 'node:module';const require=createRequire(import.meta.url);"}});
await writeFile(out,bundle.outputFiles[0].text);
const {fixture,strategyGroups,runConfig,originalGroups,amount,day,parameters,configuration,attemptNames,errorMessage,go,routeNow,DEFAULT_LIST}=await import(pathToFileURL(out));
test.after(()=>rm(dir,{recursive:true,force:true}));
const find=(tree,label)=>{const node=(tree.nodes.find(n=>n.props['aria-label']===label)??tree.nodes.find(n=>n.children.flat().includes(label)));assert.ok(node,label);return node.props;};
const settle=()=>new Promise(resolve=>setImmediate(resolve));
const run=(id,strategy_id,config={})=>({id,run_id:id,strategy_id,status:'complete',qualification:'unverified',limitations:[],metrics:{total_return:.1},manifest_file:'',manifest_sha256:'',metrics_sha256:'',source_hashes:{},config_hash:id,effective_config:config});

test('catalog module and strategy IDs group the same history without changing stored records',()=>{
 const spec={strategy_id:'signal',module:'plugins.example',name:'策略',defaults:{},parameters:[]};
 const runs=[run('a','plugins.example',{start:'2020-01-01',end:'2021-01-01',initial_cash:'100.00'}),run('b','signal'),run('c','old',{module:'plugins.example'}),run('d','unknown')];
 const before=JSON.stringify(runs),groups=strategyGroups(runs,[spec]);
 assert.equal(originalGroups(runs,[spec]).length,4);assert.equal(groups.length,2);assert.deepEqual(groups[0].runs.map(r=>r.id),['a','b','c']);assert.equal(groups[0].runs[0],runs[0]);assert.equal(JSON.stringify(runs),before);assert.equal(runConfig(runs[0]).initial_cash,'100.00');
 const ambiguous=strategyGroups([run('a','shared')],[{...spec,module:'shared'},{...spec,strategy_id:'other',module:'shared'}]);
 assert.equal(ambiguous.find(g=>g.key==='shared').runs.length,1);
});

test('the market page reads a selected security and renders its K-line', async()=>{
 const stock={代码:'sh.600000',名称:'测试证券',交易所:'上海',状态:'现存'};
 const f=fixture({'data.search':{items:[stock]},'data.bars':{dates:['2020-01-01'],candles:[[1,2,1,2]],volumes:[100]}});
 try{
  go({name:'market'});
  await f.edit('apple:market',{watch:[stock]});
  find(f.render(),'搜索股票代码或名称').onChange({target:{value:' test '}});
  assert.equal(f.core.snapshot().targets['apple:market'].values.keyword,' test ');
  await f.read('apple:market:search','data.search',{q:'test'});
  const item=f.render().nodes.find(node=>node.props.className==='rail-item');
  assert.ok(item);
  item.props.onClick();
  const bars={code:stock.代码,freq:'日',adj:'不复权'};
  await f.read('apple:market:bars','data.bars',bars);
  const tree=f.render();
  assert.match(tree.html,/测试证券/);
  const option=tree.nodes.find(node=>node.props.option).props.option;
  assert.equal(option.series[0].type,'candlestick');
  assert.deepEqual(option.xAxis[0].data,['2020-01-01']);
  assert.deepEqual(f.calls,[{operation:'data.search',data:{q:'test'}},{operation:'data.bars',data:bars}]);
  assert.ok(!tree.nodes.some(node=>node.children.includes('分时')));
 }finally{f.core.dispose()}
});

test('the data page observes one stream and writes only after user events', async()=>{
 // The console state is supplied by SSE, not by an operation read on mount.
 // Injecting it here is the same seam a server render uses; it must never turn
 // into a protocol request from the page itself.
 const snapshot={status:'live',value:{at:1,modules:[
  {key:'service',label:'系统日志',level:'error',summary:'1 个模块异常',facts:[
   {label:'运行时间',value:'2 分'},
   {label:'异常模块',value:1,detail:'行情采集 · 数据源：代理不可用'}],
   events:[{at:'2026-11-27T15:30:41',label:'沪深 · 日线采集',
    detail:'从新浪采集 新浪不复权日线（daily_sina）成功，处理 5204 条',level:'ok'},
   {at:'2026-11-28T09:12:07',label:'场内ETF · 日线采集',
    detail:'从新浪采集 ETF 不复权日线完成，处理 1476 条',level:'ok'},
   {at:'2026-11-28T10:02:11',label:'沪深 · 复权事实',
    detail:'采集 复权事实已中断，数据源代理不可用',level:'error'}],detail:'service.info'},
  {key:'collection',label:'行情采集 · 数据源',level:'ok',summary:'自动续采未开启 · 1 个数据源',facts:[
   {label:'自动续采',value:'未开启'},{label:'状态',value:'运行中'},{label:'排队等待',value:'2 个任务'}],
   tasks:[{label:'新浪不复权日线',id:'daily_sina',done:37,total:5204,at:null,records:12840}],
   events:[{at:'2026-11-28T09:12:07',label:'沪深',detail:'采集完成，处理 1476 条',level:'ok'}],detail:'collection.automatic'},
  {key:'research',label:'策略研究 · 回测',level:'ok',summary:'125 个策略 · 最近回测已完成',facts:[
   {label:'回测尝试',value:1202}],events:[],detail:'research.runs'},
  {key:'radar',label:'雷达',level:'idle',summary:'尚未扫描',facts:[],events:[],detail:'radar.scan'},
 ]}};
 const f=fixture({'collection.set_automatic':{enabled:true},'collection.start':{status:'running'}},snapshot);
 try{
  go({name:'data'});
  let tree=f.render();
  assert.match(tree.html,/系统日志/);
  assert.match(tree.html,/自动续采未开启/);
  assert.match(tree.html,/策略研究 · 回测/);
  assert.match(tree.html,/1,202/);
  assert.ok(!tree.html.includes('1970'),'counts must not be formatted as epochs');
  assert.match(tree.html,/雷达/);
  assert.match(tree.html,/刷新行情采集 · 数据源/);
  // A log line stays whole in the DOM and exposes a hover path; truncation is
  // CSS-only so screen readers, find-in-page and copy still see everything.
  const long='从新浪采集 新浪不复权日线（daily_sina）成功，处理 5204 条';
  assert.ok(tree.html.includes(long),'full log text must remain in the DOM');
  assert.ok(tree.html.includes(`title="${long}"`),'truncated lines keep a title with the full text');
  // A log is ordered by time of day, not by date only: same-day lines read in order.
  assert.ok(tree.html.includes('11-27 15:30:41'),'log needs the time of day');
  assert.ok(tree.html.includes('11-28 09:12:07'),'log keeps ISO instants readable');
  assert.match(tree.html,/中控台/,'the page is named after its role, not its data source');
  assert.equal((tree.html.match(/class="module-events log-rail"/g)??[]).length,1,
   'all history lives in one rail, not one feed per card');
  assert.ok(!tree.html.includes('日志流'),'a single log region needs no visible title');
  assert.ok(tree.html.includes('aria-label="系统日志"'),'the untitled rail still names itself for assistive tech');
  assert.ok(!tree.html.includes('aria-label="行情采集 · 数据源 日志"'),
   'a card summarises its own state and no longer owns a log feed');
  assert.ok(tree.html.includes('title="行情采集 · 数据源：代理不可用"'),
   'an anomaly count reveals the module names on hover');
  assert.ok(tree.html.includes('11-28 10:02:11'),'the rail is not clipped to three lines');
  // A reading lives in its own progress block with an ARIA value, never as a
  // bar glued under each log entry.
  assert.ok(tree.html.includes('class="module-tasks"'),'progress belongs to a dedicated task block');
  assert.ok(tree.nodes.some(node=>node.props.role==='progressbar'&&node.props['aria-valuenow']===37),
   'the current task exposes its live value to assistive tech');
  assert.ok(!tree.html.includes('event-bar'),'log lines must not carry progress bars');
  assert.ok(tree.html.includes('已处理 ')&&tree.html.includes('12,840'),
   'a live task shows how many rows it has written');
  // 37/5204 rounds to 1%, which used to render a zero-width fill and read as
  // "stopped". Keep the real sub-percent reading and a visible stop instead.
  assert.ok(tree.html.includes('0.7%'),'a sub-percent ratio keeps its honest decimal reading');
  assert.ok(tree.html.includes('width:max(6px, 1%)'),'the fill never collapses below a visible stop');
  assert.ok(tree.html.includes('已处理 37，共 5204，0.7%'),
   'assistive tech gets the ratio behind a rounded percentage');
  assert.ok(tree.html.includes('title="新浪不复权日线 · daily_sina"'),
   'the display name is human but the machine id stays reachable');
  assert.ok(tree.html.includes('lamp ok active'),'an in-flight task animates its lamp');
  assert.ok(tree.html.includes('stream-dot live'),'the observation stream shows its own liveness');
  assert.ok(find(tree,'进入策略研究 · 回测'),'each live card can drill into its module');
  assert.equal(find(tree,'自动采集').disabled,false);
  assert.equal(f.calls.length,0);
  assert.ok(!f.calls.some(call=>['collection.automatic','collection.current'].includes(call.operation)));
  find(tree,'自动采集').onChange({target:{checked:true}});
  await settle();
  find(f.render(),'启动采集').onClick();
  await settle();
  assert.deepEqual(f.calls.filter(call=>['collection.set_automatic','collection.start'].includes(call.operation)),[
   {operation:'collection.set_automatic',data:{market:'沪深',enabled:true}},
   {operation:'collection.start',data:{mode:'auto'}},
  ]);
 }finally{go({name:'market'});f.core.dispose()}
});

test('console observation is one SSE stream, not a set of polled reads',async()=>{
 const {readFile}=await import('node:fs/promises');
 const source=await readFile(new URL('../src/apple/console.ts',import.meta.url),'utf8');
 assert.ok(source.includes("new EventSource('/api/console/stream')"),'one stream must own observation');
 assert.ok(source.includes("addEventListener('console'"),'the stream must decode console events');
 assert.ok(!source.includes('fetch('),'the console must not poll through fetch');
 assert.ok(!source.includes('collection.automatic'),'diagnostic payloads must stay off the console');
 const css=await readFile(new URL('../src/apple/theme.css',import.meta.url),'utf8');
 assert.match(css,/grid-template-columns:repeat\(2,minmax\(0,1fr\)\)/,'the board must lay out as two columns');
 assert.match(css,/prefers-reduced-motion:reduce/,'motion must have a static fallback');
 assert.match(css,/\.task-track\.indeterminate/,'an unmeasured task needs an indeterminate bar');
 assert.match(css,/@keyframes task-live/,'a measured bar still pulses so it does not look hung');
 assert.match(css,/\.task-track>span\{[^}]*animation:task-live/,'the pulse binds to the real fill');
 assert.ok(!css.includes('event-bar'),'log lines must not carry progress styling');
 assert.match(css,/transform:scale\(1\.32\)/,'the lamp must animate on the compositor');
 assert.match(css,/\.lamp\.queued\{animation:lamp-live 2\.8s/,'queued work needs its own slower cadence');
 // A viewport-height cap on the card ignored where the card sits below the
 // header, so the page grew past the fold and the wheel left the rail. The
 // console now owns a fixed-height surface and only the rail scrolls.
 assert.match(css,/\.content\.console-page\{[^}]*height:calc\(100dvh - 56px\)[^}]*display:flex/,
  'the console page is a viewport-height flex surface');
 assert.match(css,/\.content\.console-page>\.console-layout\{[^}]*flex:1 1 auto/,
  'the board takes the remaining height instead of growing the page');
 assert.match(css,/\.log-rail-card\{[^}]*height:100%[^}]*min-height:0/,
  'the rail card fills its grid row, not a guessed viewport cap');
 assert.match(css,/\.log-rail\{[^}]*flex:1[^}]*min-height:0[^}]*overflow-y:auto[^}]*overscroll-behavior:contain/,
  'the rail shrinks inside the card and scrolls on its own axis');
 assert.ok(!/\.log-rail-card\{[^}]*max-height:calc\(100vh/.test(css),
  'a viewport-height cap would push the card below the fold again');
 assert.match(css,/\.console-cards\{[^}]*grid-auto-rows:max-content[^}]*overflow-y:auto/,
  'rows take their content height and the grid scrolls instead of overlapping cards');
 assert.ok(!/\.console-cards\{[^}]*align-content:start/.test(css),
  'align-content:start squeezed auto rows and pushed the tall card onto the next row');
 assert.ok(!/\.console-cards>\.card\{[^}]*align-self:start/.test(css),
  'a card no longer needs to force its own height once rows size to content');
 assert.match(css,/@media \(prefers-reduced-motion:reduce\)/,
  'the visible stop still has a static fallback');
});

test('the run page sends one trimmed server configuration path after submission', async()=>{
 const f=fixture({'cli.backtest':{run_id:'batch',intervals:[]}});
 try{
  go({name:'newRun',module:'plugins.example'});
  const tree=f.render();
  assert.equal(f.calls.length,0);
  assert.equal(find(tree,'按文件运行回测').disabled,true);
  find(tree,'配置文件路径').onChange({target:{value:' /server/config.json '}});
  assert.equal(f.calls.length,0);
  function hasConfigInput(child) {
   return child?.props?.['aria-label']==='配置文件路径'
    || (child?.props?.children != null && [child.props.children].flat().some(hasConfigInput));
  }
  const serverForm=f.render().nodes.find(node=>node.type==='form'&&node.children.some(hasConfigInput));
  assert.ok(serverForm);
  serverForm.props.onSubmit({preventDefault(){}});
  await settle();
  assert.deepEqual(f.calls,[{operation:'cli.backtest',data:{config:'/server/config.json'}}]);
 }finally{go({name:'market'});f.core.dispose()}
});

test('the run form submits once and reads its own job',async()=>{
 const module='plugins.strategies.moving_average_cross';
 const spec={module,strategy_id:module,name:'双均线',defaults:{},parameters:[]};
 const catalog={items:[spec],availability:{ready:true,datasets:[{id:'fixture'}]}};
 const f=fixture({'backtest.strategies':catalog,'backtest.submit':{job_id:'job-1'},
   'backtest.job':{job_id:'job-1',running:true,status:'running'}});
 try{
  go({name:'newRun',module});
  await f.read('apple:catalog','backtest.strategies');
  await f.edit('apple:run',{capital:'9007199254740993.10',start:'2020-01-01',end:'2020-01-03'});
  const page=f.render();
  assert.equal(find(page,'运行回测').disabled,false);
  assert.doesNotMatch(page.html,/运行预检|预检结果/);
  page.nodes.find(node=>node.type==='form').props.onSubmit({preventDefault(){}});
  await settle();
  assert.deepEqual(f.calls.slice(1),[{operation:'backtest.submit',data:{module,params:{},
    initial_cash:'9007199254740993.10',start:'2020-01-01',end:'2020-01-03',dataset_id:'fixture'}},
    {operation:'backtest.job',data:{id:'job-1'}}]);
 }finally{go({name:'market'});f.core.dispose()}
});

test('the sidebar lists destinations, and creating or opening a run is not one',()=>{
 const f=fixture();try{
  const tree=f.render();
  const nav=tree.nodes.filter(n=>n.props['data-od-id']?.startsWith('nav-'));
  // A destination is a place you can be without first choosing an object.
  // "新建回测" is an action and "回测结果" is whatever you last opened, so
  // neither can be a peer of 行情 — they live at #/runs/new and #/runs/<id>.
  assert.deepEqual(nav.map(n=>n.props['data-od-id']),['nav-paper','nav-market','nav-strategies','nav-radar','nav-data']);
  assert.match(tree.html,/行情/);assert.match(tree.html,/中控台/);
  assert.doesNotMatch(tree.html,/数据审核|数据同步|营销/);
  assert.equal(f.calls.length,0);
  nav.find(node=>node.props['data-od-id']==='nav-radar').props.onClick();
  assert.deepEqual(routeNow(),{name:'radar'});
  assert.match(f.render().html,/<h1>雷达<\/h1>/);
  const dailyLink=find(f.render(),'国家队入场');
  assert.equal(dailyLink.href,'#/radar/daily');
  go({name:'radarTarget',target:'daily'});
  assert.deepEqual(routeNow(),{name:'radarTarget',target:'daily'});
 }finally{go({name:'market'});f.core.dispose()}
});

test('every screen has an address, and a bad address resolves to something real',async()=>{
 const {parse,href,DEFAULT_LIST}=await import(pathToFileURL(out)).then(m=>m.router??m);
 const list={...DEFAULT_LIST};
 assert.deepEqual(parse('#/strategies'),{name:'strategies',list});
 assert.deepEqual(parse('#/strategies/plugins.example?'),{name:'strategy',key:'plugins.example'});
 assert.deepEqual(parse('#/runs/attempt-1'),{name:'run',id:'attempt-1'});
 assert.deepEqual(parse('#/runs/new?module=plugins.example'),{name:'newRun',module:'plugins.example'});
 assert.deepEqual(parse('#/radar'),{name:'radar'});
 // Round trip: what a page writes is what a page can read back.
 for(const route of [{name:'market'},{name:'strategies',list:{...list,q:'均线',page:3}},{name:'strategy',key:'a b'},{name:'run',id:'x/y'},{name:'newRun',module:'m'},{name:'radar'},{name:'data'}]){
  assert.deepEqual(parse(href(route)),route);
 }
 // An unknown or truncated address is not a blank screen.
 assert.deepEqual(parse('#/nonsense'),{name:'market'});
 assert.deepEqual(parse('#/strategies/'),{name:'strategies',list});
 assert.equal(parse('#/runs/').name,'market');
});

test('the strategy list is sorted, searchable and paged by facts the archive can prove',async()=>{
 const router=await import(pathToFileURL(out));
 const spec=(id,name)=>({strategy_id:id,module:'plugins.'+id,name,description:'规则',defaults:{},parameters:[]});
 const catalog={items:[spec('alpha','甲策略'),spec('beta','乙策略')]};
 const runs=[run('a1','alpha'),run('a2','alpha'),run('a3','alpha'),run('b1','beta')];
 const f=fixture({'research.runs':{items:runs,total:4},'backtest.strategies':catalog});
 try{
  await f.read('apple:archives','research.runs',{limit:1000});await f.read('apple:catalog','backtest.strategies');
  // Default order is attempt count, descending: the strategy you actually use
  // is the one at the top, and the order is a stated fact, not an accident.
  router.go({name:'strategies',list:{...router.DEFAULT_LIST}},true);
  let tree=f.render();
  assert.ok(tree.html.indexOf('甲策略')<tree.html.indexOf('乙策略'),'more attempts first');
  assert.match(tree.html,/点一行进入策略详情/);
  assert.doesNotMatch(tree.html,/最近一次/,'no column claims a recency the archive cannot prove');

  // Searching by name narrows the list without losing the other strategy's data.
  router.go({name:'strategies',list:{...router.DEFAULT_LIST,q:'乙'}},true);
  tree=f.render();
  assert.doesNotMatch(tree.html,/甲策略/);assert.match(tree.html,/乙策略/);
  assert.match(tree.html,/1 个策略/);

  // An address that matches nothing says so instead of showing everything.
  router.go({name:'strategies',list:{...router.DEFAULT_LIST,q:'不存在的策略'}},true);
  assert.match(f.render().html,/没有符合筛选条件的策略/);
  router.go({name:'market'},true);
 }finally{router.go({name:'market'},true);f.core.dispose()}
});

test('a screen addressed at an object that is not there says so, and shows nothing else',async()=>{
 const router=await import(pathToFileURL(out));
 const spec={strategy_id:'alpha',module:'plugins.alpha',name:'甲策略',description:'规则',defaults:{},parameters:[]};
 const f=fixture({'research.runs':{items:[run('a1','alpha')],total:1},'backtest.strategies':{items:[spec]}});
 try{
  await f.read('apple:archives','research.runs',{limit:1000});await f.read('apple:catalog','backtest.strategies');
  // A stale or wrong strategy address must not resolve to "the first strategy":
  // that would put another object's numbers under this address.
  router.go({name:'strategy',key:'gone'},true);
  let html=f.render().html;
  assert.match(html,/策略不在存档中/);assert.doesNotMatch(html,/甲策略/);
  assert.match(html,/返回策略列表/);

  router.go({name:'run',id:'gone'},true);
  html=f.render().html;
  assert.match(html,/这次回测不在存档中/);assert.doesNotMatch(html,/甲策略/);

  // The real object still opens, at its own address.
  router.go({name:'strategy',key:'alpha'},true);
  html=f.render().html;
  assert.match(html,/甲策略/);assert.match(html,/配置尝试/);
  router.go({name:'market'},true);
 }finally{router.go({name:'market'},true);f.core.dispose()}
});

test('the strategy detail paginates distinct attempts and opens the correct archive', async()=>{
 const spec={strategy_id:'signal',module:'plugins.example',name:'测试策略',description:'规则',defaults:{},parameters:[]};
 const runs=Array.from({length:21},(_,index)=>run('attempt-'+String(index+1).padStart(2,'0'),index%2?spec.strategy_id:spec.module));
 const f=fixture({'research.runs':{items:runs},'backtest.strategies':{items:[spec]}});
 try{
  await f.read('apple:archives','research.runs',{limit:2000});
  await f.read('apple:catalog','backtest.strategies');
  go({name:'strategy',key:spec.strategy_id});
  const first=f.render();
  assert.match(first.html,/测试策略/);
  assert.match(first.html,/尝试 20</);
  assert.doesNotMatch(first.html,/尝试 21<|attempt-01|attempt-02/);
  find(first,'下一页').onClick();
  const second=f.render();
  assert.match(second.html,/尝试 21</);
  find(second,'尝试 21').onClick({stopPropagation(){}});
  assert.deepEqual(routeNow(),{name:'run',id:runs[20].id});
 }finally{go({name:'market'});f.core.dispose()}
});

test('format and parameter names preserve data; unknown metadata stays explicit',()=>{
 assert.equal(amount('1000000'),'1,000,000');assert.equal(amount('10000000000000001.99'),'10,000,000,000,000,001.99');assert.equal(amount('-0.005'),'-0.01');assert.equal(amount(null),'未提供');assert.equal(day('2024-06-30T23:59:59.999999+00:00'),'2024-06-30');assert.equal(day('2024-02-30'),'未提供');
 const spec={parameters:[{key:'window',label:'观察周期',type:'integer',unit:'天'}]};
 const value=run('secret','module',{params:{window:20,hidden_key:4},market:{codes:['600000','000001']},start:'2024-01-01',end:'2024-12-31',initial_cash:'1000000'}),before=JSON.stringify(value);
 assert.deepEqual(parameters(value,spec),[{name:'观察周期',value:'20 天'},{name:'参数名称未提供',value:'4'}]);assert.equal(configuration(value,spec)[0].value,'600000、000001');assert.equal(JSON.stringify(value),before);
 const names=Object.fromEntries(attemptNames([value]));assert.equal(attemptNames([run('aaa','module'),value],names).get('secret'),'尝试 1');
});

test('the run result displays its equity, stored configuration and paged trade data',async()=>{
 const spec={strategy_id:'signal',module:'plugins.example',name:'测试策略',description:'规则',defaults:{},parameters:[]};
 const archive=run('attempt-one',spec.strategy_id,{start:'2019-01-01',end:'2020-12-31',initial_cash:'100000.00'});
 const orderId='f'.repeat(64);
 const trade={order_id:orderId,symbol:'600000',side:'buy',trade_date:'2020-01-02T00:00:00.000001+00:00',shares:11600,price:34.27,gross_amount:397532,commission:99.38,stamp_duty:0,transfer_fee:3.98,status:'filled'};
 const equity=[{at:'2019-01-01',equity:100000},{at:'2020-12-31',equity:110000}];
 const f=fixture({
  'research.runs':{items:[archive]},'backtest.strategies':{items:[spec]},
  'research.run':({offset})=>({...archive,manifest:{},equity,evidence:[],trades_total:51,
   trades:offset===0?Array.from({length:50},()=>trade):[{...trade,side:'sell'}]}),
  'research.benchmark':{points:[{at:'2019-01-01',close:100},{at:'2020-12-31',close:120}]},
 });
 try{
  await f.read('apple:archives','research.runs',{limit:2000});
  await f.read('apple:catalog','backtest.strategies');
  go({name:'run',id:archive.id});
  await f.read('apple:result:detail','research.run',{id:archive.id,offset:0});
  const page=f.render();
  const chart=page.nodes.find(node=>node.props.option).props.option;
  assert.deepEqual(chart.series[0].data,[100000,110000]);
  find(page,'基准对照').onChange({target:{value:'test-index'}});
  await f.read('apple:result:benchmark','research.benchmark',{id:'test-index',start:'2019-01-01',end:'2020-12-31'});
  const comparison=f.render().nodes.find(node=>node.props.option).props.option;
  assert.deepEqual(comparison.series[1].data,[100000,120000]);
  find(f.render(),'配置详情').onClick();
  assert.match(f.render().html,/100,000/);
  assert.match(f.render().html,/2019-01-01/);
  find(f.render(),'成交记录').onClick();
  const trades=f.render();
  assert.deepEqual(trades.nodes.filter(node=>node.type==='th').map(node=>node.children[0]),
   ['日期','证券','买卖','数量','价格','金额','佣金','印花税','过户费','状态']);
  assert.match(trades.html,/397,532/);
  assert.match(trades.html,/买入/);
  assert.ok(!trades.html.includes(orderId));
  find(trades,'下一页').onClick();
  const offset=f.core.snapshot().targets['apple:result'].values.offset;
  assert.equal(offset,50);
  const inputs={id:archive.id,offset};
  await f.read('apple:result:detail','research.run',inputs);
  assert.deepEqual(f.calls.at(-1),{operation:'research.run',data:inputs});
  assert.match(f.render().html,/卖出/);
  assert.equal(find(f.render(),'下一页').disabled,true);
 }finally{go({name:'market'});f.core.dispose()}
});

test('technical errors are classified without leaking original text',async()=>{
 const secret='a'.repeat(64),raw='Traceback /private/service/plugins.example.py sha256 '+secret;
 const f=fixture({'research.runs':new Error(raw)});
 try{
  go({name:'strategies',list:DEFAULT_LIST});
  assert.doesNotMatch(errorMessage(raw),new RegExp(secret+'|Traceback|plugins|/private'));
  await f.read('apple:archives','research.runs',{limit:2000});
  const page=f.render();
  assert.match(page.html,/操作失败|服务请求失败/);
  assert.doesNotMatch(page.html,new RegExp(secret+'|Traceback|plugins|/private'));
 }finally{go({name:'market'});f.core.dispose()}
});

test('the market has one detail pane and keeps collection controls on the data page',()=>{
 const f=fixture();
 try{
  go({name:'market'});
  const tree=f.render();
  assert.equal(tree.nodes.filter(node=>node.props['data-od-id']==='market-detail').length,1);
  assert.doesNotMatch(tree.html,/collection\.start|collection\.set_automatic|启动采集/);
 }finally{f.core.dispose()}
});

test('recorded security selections remain visible in configuration summaries',()=>{
 const value=run('stored','signal',{symbols:['600009','000002']});
 assert.equal(configuration(value)[0].value,'600009、000002');
 const combined=run('both','signal',{market:{codes:['600009']},symbols:['600009','000002']});
 assert.equal(configuration(combined)[0].value,'600009、000002');
});

test('an archived run still fetches its own detail on open',async()=>{
 // The run list carries headers only; equity, trades and the effective config
 // come from research.run. Gating that request on whether the run is already in
 // the cached archive page left a known run showing "读取中" forever.
 const {readFile}=await import('node:fs/promises');
 const source=await readFile(new URL('../src/apple/Result.tsx',import.meta.url),'utf8');
 const detail=source.split('\n').find(line=>line.includes("'apple:result:detail'")&&line.includes('research.run'));
 assert.ok(detail,'run detail operation must exist');
 assert.ok(!/!known|\bknown\b/.test(detail),'detail must not be gated on archive membership: '+detail);
 assert.match(detail,/,\s*!!runId\s*\)\s*;/, 'only the enabled flag is passed; automatic stays at its default: '+detail);
});

test('benchmark window follows the equity curve instead of a fixed 2020 start',async()=>{
 // A fixed start truncated the comparison line for every run whose backtest
 // began earlier, although the index dataset reaches back to 2003.
 const {readFile}=await import('node:fs/promises');
 const source=await readFile(new URL('../src/apple/Result.tsx',import.meta.url),'utf8');
 assert.ok(!source.includes("'2020-01-01'"),'benchmark start must not be hard-coded');
 assert.ok(/start:\s*day\(equity\[0\]\.at\)/.test(source),'benchmark start must come from the first equity day');
 assert.ok(/end:\s*day\(equity\[equity\.length - 1\]\.at\)/.test(source),'benchmark end must come from the last equity day');
});

test('kline drag and wheel pan the window instead of zooming it',async()=>{
 // A horizontal swipe should walk through time, matching the trading-chart
 // convention. The inside dataZoom defaults (wheel=zoom, no zoomLock) made the
 // gesture feel like a resize, so pin the pan-only configuration.
 const {readFile}=await import('node:fs/promises');
 const source=await readFile(new URL('../src/apple/Market.tsx',import.meta.url),'utf8');
 const lines=source.split('\n');
 const start=lines.findIndex(line=>line.includes("type: 'inside'")&&line.includes('xAxisIndex'));
 assert.ok(start>=0,'inside dataZoom must exist');
 const block=lines.slice(start,start+3).join('\n');
 for(const flag of ['zoomLock: true','moveOnMouseMove: true','moveOnMouseWheel: true','zoomOnMouseWheel: false'])
   assert.ok(block.includes(flag),'missing pan flag: '+flag);
});

test('market kline reads the stored span and has no range picker',async()=>{
 // The chart shows every stored session. The old 250-session default and the
 // "涨跌区间" date inputs are gone; index cards use each benchmark's own span.
 const {readFile}=await import('node:fs/promises');
 const source=await readFile(new URL('../src/apple/Market.tsx',import.meta.url),'utf8');
 assert.ok(!source.includes('benchStart'),'range picker state must be gone');
 assert.ok(!source.includes('涨跌区间'),'range picker label must be gone');
 assert.ok(!source.includes('type="date"'),'no date inputs remain on the market page');
 // data.bars must not be pinned to a window: no start/end in its request.
 const barsCall=source.split('\n').find(line=>line.includes("'data.bars'"));
 assert.ok(barsCall&&!barsCall.includes('start')&&!barsCall.includes('end'),'bars request must not pass a window');
});

test('paper log distinguishes pending orders, fills, cancellations and a recorded hold',async()=>{
 const plan={as_of:'2026-12-02',next_session:'2026-12-03',
  orders:[{symbol:'A',side:'buy',shares:100},{symbol:'B',side:'sell',shares:200}]};
 const f=fixture({'paper.report':{rows:[{at:'2026-12-03',equity:1000,executed_plan:plan,
  trades:[{symbol:'A',side:'buy',shares:100,price:2,gross_amount:200}],
  cancelled:[{symbol:'B',side:'sell',shares:200,reason:'session_ended'}]}],
  today:{cash:800,positions:{A:100},equity:1000},
  plan:{as_of:'2026-12-03',next_session:'2026-12-04',orders:[]}}});
 try{
  go({name:'paper'});
  await f.read('apple:paper','paper.report',{});
  const html=f.render().html;
  for(const action of ['准备买入','准备卖出','买入','撤销卖单','什么都不做','session_ended'])
   assert.ok(html.includes(action),action);
  assert.ok(!html.includes('等待策略决策'));
 }finally{go({name:'market'});f.core.dispose()}
});

test('paper workspace stays viewport-bounded and collapses long order lists and history',async()=>{
 const orders=Array.from({length:25},(_,i)=>({symbol:`sh.6000${String(i).padStart(2,'0')}`,side:'buy',shares:100*(i+1),reason:'regime_h8'}));
 const rows=Array.from({length:45},(_,i)=>({
  at:`2026-10-${String((i%28)+1).padStart(2,'0')}-${i}`,
  equity:1_000_000+i*1000,cash:900_000,positions:{'sh.600000':100},trades:[],
 }));
 const f=fixture({'paper.report':{rows,today:{at:rows[rows.length-1].at,equity:1_044_000,cash:900_000,positions:{'sh.600000':100}},
  previous:{at:rows[rows.length-2].at,equity:1_043_000},change:1000,change_pct:0.001,since_start_pct:0.044,days:45,
  plan:{as_of:'2026-12-04',next_session:'2026-12-07',orders}}});
 try{
  go({name:'paper'});
  await f.read('apple:paper','paper.report',{});
  const html=f.render().html;
  assert.ok(html.includes('paper-page'),'paper route uses viewport-locked container');
  assert.ok(html.includes('下日委托 (25)'),'blotter tab shows order count');
  assert.ok(html.includes('当前持仓 (1)'),'blotter tab shows position count');
  assert.ok(html.includes('历史净值 (45)'),'blotter tab shows ledger row count');
  assert.ok(html.includes('展开全部 25 条委托'),'long plan list is collapsed inside log rail');
  assert.ok(html.includes('加载更早记录（还有 15 天）'),'long daily log is paginated inside rail');
 }finally{go({name:'market'});f.core.dispose()}
});

test('paper workspace renders live opening fills and intraday MTM marks',async()=>{
 const f=fixture({'paper.report':{
  rows:[{at:'2026-12-04',equity:1_000_000,cash:1_000_000,positions:{}}],
  today:{at:'2026-12-04',equity:1_000_000,cash:1_000_000,positions:{}},
  plan:null,
  session:{at:'2026-12-07',executed_at:'2026-12-07T09:31:00+08:00',cash:960_000,
   positions:{'sh.600308':15000},trades:[{symbol:'sh.600308',side:'buy',shares:15000,price:2.53,gross_amount:37950}]},
  live:{at:'2026-12-07',quote_at:'2026-12-07T11:30:00+08:00',phase:'trading',cash:960_000,market_value:39000,
   equity:999_000,positions:{'sh.600308':15000},change:-1000,change_pct:-0.001,since_start_pct:-0.001,
   marks:{'sh.600308':{name:'华泰股份',shares:15000,cost:2.53,open:2.52,previous_close:2.53,price:2.60,market_value:39000,pnl:1050,pnl_pct:0.0277,change_pct:0.0277}}},
 }});
 try{
  go({name:'paper'});
  await f.read('apple:paper','paper.report',{});
  const html=f.render().html;
  for(const token of ['盘中实时','开盘已成交','华泰股份','sh.600308','买入'])
   assert.ok(html.includes(token),token);
  assert.ok(!html.includes('等待策略决策'),'executed live session does not show waiting warning');
 }finally{go({name:'market'});f.core.dispose()}
});
