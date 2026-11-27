$ErrorActionPreference='Stop'
$csv=Join-Path $PSScriptRoot 'results\controlled-comparison.csv'
$rows=@(Import-Csv $csv)
$json=ConvertTo-Json -InputObject $rows -Depth 5 -Compress
$json=$json.Replace('<','\u003c')
$template=@'
<!doctype html><html lang="ru"><meta charset="utf-8"><title>SIS 3: controlled experiments</title>
<style>body{font:16px system-ui;background:#101722;color:#e7edf5;max-width:1200px;margin:30px auto;padding:20px}h1{font-size:28px}section{background:#1c2736;border-radius:12px;padding:20px;margin:20px 0}.row{display:grid;grid-template-columns:210px 1fr 120px;gap:12px;align-items:center;margin:10px 0}.bar{background:#65b5ff;height:18px;border-radius:3px}.track{background:#263449}table{border-collapse:collapse;width:100%;font-size:13px}td,th{padding:9px;border-bottom:1px solid #405064;text-align:left}.note{color:#b5c4d6}</style>
<h1>SIS 3: сравнение вариантов</h1><p>1000 GET/с + 1000 CREATE/с, 60 секунд. Перед каждым прогоном: 100 000 паст и 100 000 ключей. Прогрев: 30 секунд GET, без записи.</p>
<p class="note">Статический отчёт из k6, не поток Prometheus. Каждый повтор показан отдельно. Пропуски и нарушения порогов не скрываются. Эти результаты нельзя напрямую сравнивать со старыми прогонами с прогревом CREATE.</p><main id="charts"></main><section><h2>Все результаты</h2><div id="table"></div></section>
<script>const rows=__DATA__;
const root=document.getElementById('charts');
for(const op of ['get','create']){for(const [field,title] of [['p95_ms','p95, мс'],['p99_ms','p99, мс'],['SuccessRPS','Успешных запросов/с'],['Dropped','Пропущено запусков']]){
 const data=rows.filter(r=>r.Operation===op);const max=Math.max(1,...data.map(r=>Number(r[field])));const s=document.createElement('section');const h=document.createElement('h2');h.textContent=op.toUpperCase()+' — '+title;s.append(h);
 for(const r of data){const line=document.createElement('div');line.className='row';const label=document.createElement('span');label.textContent=r.Variant+' / повтор '+r.Repeat;const track=document.createElement('div');track.className='track';const bar=document.createElement('div');bar.className='bar';bar.style.width=(100*Number(r[field])/max)+'%';track.append(bar);const value=document.createElement('span');value.textContent=Number(r[field]).toFixed(field==='Dropped'?0:2);line.append(label,track,value);s.append(line)}root.append(s);
}}
const fields=['Variant','Repeat','Operation','Pool','p50_ms','p95_ms','p99_ms','SuccessRPS','Dropped','ErrorRate','WarmupExit','MeasurementExit','ReplicationStateValid'];const table=document.createElement('table');const head=table.insertRow();for(const f of fields){const th=document.createElement('th');th.textContent=f;head.append(th)}for(const r of rows){const tr=table.insertRow();for(const f of fields){tr.insertCell().textContent=r[f]??''}}document.getElementById('table').append(table);
</script></html>
'@
[IO.File]::WriteAllText((Join-Path $PSScriptRoot 'results\controlled-report.html'),$template.Replace('__DATA__',$json),(New-Object Text.UTF8Encoding($false)))
