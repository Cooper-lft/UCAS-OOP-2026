"""校验消息转发实验的原始 CSV，并按目标数汇总中位数。"""

import csv,statistics as st
def load(name):
    """读取 name 对应的 CSV，把指标转为数字，并核对接收数和 JFR 线程计数。"""
    with open(name+'.csv') as f:
        rows=[{k:float(v) for k,v in row.items()} for row in csv.DictReader(f)]
    assert rows, f'{name}.csv is empty'
    for row in rows:
        assert row['bad']==0 and row['received']==row['targets']*100
        if name=='formal':assert row['workers']==row['ended']==row['received']
    return rows
plain=load('plain')
jfr=load('formal')
with open('summary.csv','w',newline='') as f:
    w=csv.writer(f)
    fields='threads0 peak allStarted heap0 heapMax private0 privateMax delta elapsed_ms cpu_ms'.split()
    w.writerow(['targets','JFR_workers','JFR_meanLife_ms']+fields+['peakMin','peakMax','minDelta','maxDelta'])
    targets = sorted({int(row['targets']) for row in plain})
    assert set(targets) == {int(row['targets']) for row in jfr}
    for n in targets:
        def vals(data,key):
            """从 data 中取出当前目标数对应的 key 指标，返回数值列表。"""
            return [r[key] for r in data if r['targets']==n]
        def median(data,key):
            """返回 data 中当前目标数对应的 key 指标的中位数。"""
            return st.median(vals(data,key))
        assert len(vals(plain,'peak'))==len(vals(jfr,'peak'))
        row=[n,median(jfr,'workers'),median(jfr,'meanLife_ms')]+[median(plain,k) for k in fields]+[func(vals(plain,k)) for k in ('peak','delta') for func in (min,max)]
        w.writerow(row)
        print(row)
