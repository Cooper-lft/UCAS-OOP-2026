"""汇总正式转发对照。按轮取中位数，投递数和错误数按组累加，诊断与性能分开。"""
import csv,json,sys,re,statistics
from pathlib import Path
root=Path(sys.argv[1])
groups={}
rows=[]
for file in sorted(root.glob('*/result.json')):
    x=json.loads(file.read_text())
    lag=[int(a)/1e6 for a in re.findall(r'LAG_NS (\d+)',file.with_name('stderr.log').read_text(errors='replace'))]
    x['max_lag_ms']=max(lag,default=None)
    if x['mode']=='fixed' and len(lag)!=100:raise ValueError(file)
    if x['diagnostic']=='profile' and (len(x['nmt'])!=11 or len(x['jfr'])!=2):raise ValueError(file)
    x['thread_committed_peak_mib']=max([a[1]/1024 for a in x['nmt']],default=None)
    if x['received']!=x['accepted']*x['targets'] or x['errors']:raise ValueError(file)
    groups.setdefault((x['diagnostic'],x['mode'],x['targets'],x['version']),[]).append(x)
    rows.append(x)
def save(name,items):
    """把记录列表 items 写入指定名称的 CSV。"""
    with (root/name).open('w',encoding='utf-8-sig',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=list(items[0]))
        writer.writeheader()
        writer.writerows(items)
save('trials.csv',rows)
summary=[]
for key,group in sorted(groups.items()):
    result=dict(zip(['diagnostic','mode','targets','version'],key))
    result['rounds']=len(group)
    for field in ['expected','received','rejected','errors']:
        result[field]=sum(x[field] for x in group)
    for field in ['private','working','heap','peak','started','cpu','elapsed','p95','p99','thread_committed_peak_mib','max_lag_ms']:
        values=[x[field] for x in group if x[field]!=None]
        result[field]=round(statistics.median(values),3) if values else None
    summary.append(result)
save('summary.csv',summary)
print(len(rows),'rounds',len(summary),'groups')
if len(rows)!=86:raise RuntimeError('轮次不完整')

