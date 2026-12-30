"""在本机启动指定规模的 Ripple 集群，测量资源占用和消息投递。"""

from pathlib import Path
import argparse,csv,hashlib,json,os,re,socket,sqlite3,subprocess,sys,tarfile,time,traceback,uuid,zlib
from concurrent.futures import ThreadPoolExecutor,as_completed
from html.parser import HTMLParser
from urllib.request import Request,urlopen
from urllib.parse import urlencode
from datetime import datetime,timezone
from windows_metrics import Job,system_memory,process_memory,thread_counts,tcp_counts
from prepare import JAVA, prepare as compile_variant
ROOT = Path(__file__).resolve().parents[1] / 'target' / 'scale'
CREATE=0x08000000

def log(event,**kw):
    """将 event 和附带字段 kw 作为一行带 UTC 时间戳的 JSON 写入标准输出。"""
    print(json.dumps(dict(time=datetime.now(timezone.utc).isoformat(),event=event,**kw)),flush=True)
def prepare():
 """编译当前版本，保存编译清单，并返回运行集群所需的类路径。"""
 cp, manifest = compile_variant('extension')
 runtime = ROOT / 'runtime'
 runtime.mkdir(parents=True, exist_ok=True)
 (runtime / 'compiled.json').write_bytes(manifest.read_bytes())
 return cp

class Rows(HTMLParser):
 def __init__(self):
     """初始化 HTML 表格的行、列和当前单元格缓冲区。"""
     super().__init__();self.rows=[];self.cells=None;self.buf=None
 def handle_starttag(self,tag,attrs):
  """根据 tag 开始记录表格行或单元格，attrs 由解析器传入。"""
  if tag=='tr':self.cells=[]
  elif tag=='td' and self.cells is not None:self.buf=[]
 def handle_data(self,text):
  """将 HTML 文本 text 加入当前单元格缓冲区。"""
  if self.buf is not None:self.buf.append(text)
 def handle_endtag(self,tag):
  """根据 tag 将当前单元格归入所在行，或保存已经结束的行。"""
  if tag=='td' and self.buf is not None:self.cells.append(''.join(self.buf).strip());self.buf=None
  elif tag=='tr' and self.cells is not None:
   if self.cells:self.rows.append(self.cells)
   self.cells=None

def http(port,path,fields=None,timeout=3):
 """访问回环地址上的 port 和 path。fields 非空时提交表单，timeout 为超时秒数，返回响应文本。"""
 data=None if fields is None else urlencode(fields).encode('ascii')
 with urlopen(Request(f'http://127.0.0.1:{port}'+path,data=data),timeout=timeout) as r:
  if r.status!=200:raise RuntimeError('HTTP '+str(r.status))
  return r.read().decode('utf-8')
def get_values(port):
 """读取 port 对应页面中的 scale-study 配置，返回配置字典和完整页面。"""
 text=http(port,'/Config/Get',timeout=8);p=Rows();p.feed(text)
 return {row[2]:row[3] for row in p.rows if len(row)>=5 and row[1]=='scale-study'},text

def fixed_keys():
 # Fixed 128 keys, greedily cover all 64 candidate positions, then pad deterministically.
 """生成固定配置键列表，覆盖多个服务端候选位置，便于重复对照。"""
 selected=[];covered=set()
 for i in range(10000):
  key=f'key-{i}';first=zlib.crc32(('scale-study'+key).encode())%200;targets={(first+j)%64 for j in range(3)}
  if not targets<=covered:selected.append(key);covered|=targets
  if len(covered)==64:break
 i=0
 while len(selected)<128:
  key=f'key-{i}';i+=1
  if key not in selected:selected.append(key)
 return selected

class Case:
 def __init__(self,args,s,c,repeat,cp):
  """初始化一轮实验。args 是参数，s 和 c 是服务器与客户端数量，repeat 是轮次，cp 是类路径。"""
  self.args=args;self.s=s;self.c=c;self.repeat=repeat;self.cp=cp;self.procs=[];self.handles=[];self.manifest=[];self.events=[];self.phase='startup';self.lastsample=0;self.samples=[]
  self.token=uuid.uuid4().hex[:10];self.out=ROOT/'runs'/f'{args.axis}-s{s}-c{c}-{args.profile}-r{repeat}-{self.token}';self.out.mkdir(parents=True)
  self.job=Job(int(args.budget_gib*1024**3));self.starttime=time.monotonic();self.expected={};self.keys=fixed_keys()[:getattr(args,'key_count',128)] if args.axis=='server' else ['hotspot'];self.ok=False
  self.port_offset=getattr(args,'port_offset',0)
  self.nodes=','.join(f'{i}:127.0.0.1:{self.server_props(i)["apiPort"]}' for i in range(1,s+1))
  self.config=dict(vars(args),servers=s,clients=c,repeat=repeat,keys=self.keys,token=self.token,host_memory=system_memory(),logical_cpus=os.cpu_count(),jvm_xms_mib=32,jvm_xmx_mib=128,source_digest=json.loads((ROOT/'runtime/compiled.json').read_text()),receiver_log='SyncRequestHandler and DispatchRequestHandler INFO, default ERROR; timestamps UTC; arrival before persistence')
  (self.out/'config.json').write_text(json.dumps(self.config,indent=2),encoding='utf-8')
 def server_props(self,i):
  """为编号 i 的服务器构造 JVM 属性，包括端口、数据库路径和传播设置。"""
  return dict(id=i,address='127.0.0.1',apiPort=31000+self.port_offset+i,uiPort=32000+self.port_offset+i,
              storageLocation=f's{i:03d}.db',protocol='hashing',candidateCount=3,divisor=200,nodes=getattr(self,'nodes',None))
 def client_props(self,i):
  """为编号 i 的客户端构造 JVM 属性，包括端口、数据库路径和服务器列表。"""
  return dict(address='127.0.0.1',apiPort=35000+self.port_offset+i,uiPort=36000+self.port_offset+i,
              storageLocation=f'c{i:03d}.db',nodeSelector='hashing',candidateCount=3,divisor=200,nodes=self.nodes)
 def check(self):
  """检查本轮 JVM 是否异常退出及主机是否还有足够提交空间。"""
  dead=[(v['label'],p.returncode) for p,v in zip(self.procs,self.manifest) if p.poll() is not None]
  if dead:raise RuntimeError('JVM exited: '+str(dead))
  if system_memory()['avail_page']<512*1024**2:raise RuntimeError('host commit headroom below 512 MiB')
 def sample(self,force=False):
  """读取当前各进程的资源指标。force 为真时立即采样。"""
  if not force and time.monotonic()-self.lastsample<5:return
  self.check();self.lastsample=time.monotonic();ids=[p.pid for p in self.procs];threads=thread_counts(ids);stamp=time.time()
  try:tcp=tcp_counts(ids)
  except OSError as error:
   if error.errno!=5:raise
   tcp={pid:{'established':None,'listen':None} for pid in ids}
  data=[]
  for p,m in zip(self.procs,self.manifest):data.append(dict(epoch=stamp,elapsed=time.monotonic()-self.starttime,phase=self.phase,label=m['label'],pid=p.pid,**process_memory(p._handle),threads=threads[p.pid],tcp_established=tcp[p.pid]['established'],tcp_listen=tcp[p.pid]['listen']))
  with (self.out/'samples.csv').open('a',newline='',encoding='utf-8') as f:
   w=csv.DictWriter(f,fieldnames=list(data[0]));
   if f.tell()==0:w.writeheader()
   w.writerows(data)
  endpoints=None if any(x['tcp_established'] is None for x in data) else sum(x['tcp_established'] for x in data)
  total=dict(epoch=stamp,elapsed=time.monotonic()-self.starttime,phase=self.phase,private_bytes=sum(x['private_bytes'] for x in data),working_set=sum(x['working_set'] for x in data),threads=sum(x['threads'] for x in data),tcp_endpoints=endpoints,job_peak=self.job.peak(),host_available=system_memory()['avail_phys'])
  self.samples.append(total)
  with (self.out/'totals.csv').open('a',newline='',encoding='utf-8') as f:
   w=csv.DictWriter(f,fieldnames=list(total));
   if f.tell()==0:w.writeheader()
   w.writerow(total)
 def start(self,label,main,props):
  """以标签 label 启动 JVM，通过 main 指定主类并传入 props 中的属性。"""
  for port in [props['apiPort'],props['uiPort']]:
   with socket.socket() as sock:sock.bind(('127.0.0.1',port))
  base=[str(JAVA/'java.exe'),'-Xms32m','-Xmx128m','-XX:NativeMemoryTracking=summary','-Djava.io.tmpdir='+str(self.out),'-Duser.timezone=UTC','-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-Dorg.slf4j.simpleLogger.showDateTime=true','-Dorg.slf4j.simpleLogger.dateTimeFormat=yyyy-MM-dd_HH:mm:ss.SSS']
  if self.args.profile=='cpu2':base+=['-XX:ActiveProcessorCount=2']
  if getattr(self.args,'stripes',None):base+=['-Dripple.sqlite.ackLockStripes='+str(self.args.stripes)]
  if label.startswith('c'):
   base+=['-Dorg.slf4j.simpleLogger.log.ripple.client.core.tcp.handler.SyncRequestHandler=info','-Dorg.slf4j.simpleLogger.log.ripple.client.core.tcp.handler.DispatchRequestHandler=info']
  command=base+['-D'+key+'='+str(value) for key,value in props.items()]+['-cp',self.cp,main]
  h=(self.out/(label+'.log')).open('wb');self.handles.append(h)
  proc=subprocess.Popen(command,cwd=self.out,stdout=h,stderr=subprocess.STDOUT,creationflags=CREATE)
  try:self.job.assign(proc)
  except Exception:proc.terminate();raise
  self.procs.append(proc);self.manifest.append(dict(label=label,pid=proc.pid,command=command,database=props['storageLocation'],ui=props['uiPort']))
  (self.out/'processes.json').write_text(json.dumps(self.manifest,indent=2),encoding='utf-8')
  self.sample(True)
 def wait_ready(self,ports,deadline=120):
  """等待 ports 指定的 HTTP 服务就绪，deadline 为等待上限，单位为秒。"""
  pending=set(ports);end=time.monotonic()+deadline
  with ThreadPoolExecutor(max_workers=12) as pool:
   while pending:
    self.check();self.sample()
    futures={pool.submit(http,port,'/Config/Get',None,2):port for port in pending}
    for f in as_completed(futures):
     try:f.result();pending.discard(futures[f])
     except Exception:pass
    if time.monotonic()>end:raise TimeoutError('readiness timeout '+str(sorted(pending)))
    if pending:time.sleep(.5)
 def sleep(self,seconds):
  """等待 seconds 秒，期间持续检查实验进程并采样。"""
  end=time.monotonic()+seconds
  while time.monotonic()<end:self.sample();time.sleep(min(.5,max(0,end-time.monotonic())))
 def publish(self,key,seq):
  """写入指定 key 的配置，seq 标识本次更新，供接收端核对。"""
  stamp=int(time.time()*1000);prefix=f'B{self.token}-Q{seq:07d}-T{stamp}-K{key}-';value=prefix+'x'*(max(0,getattr(self.args,'payload_bytes',256)-len(prefix)))
  record=dict(seq=seq,key=key,value=value,epoch_ms=stamp,status='submitted',http_ms=None)
  t=time.monotonic()
  try:http(36001,'/Config/Modify',dict(applicationName='scale-study',key=key,value=value),timeout=5)
  except Exception as e:record['status']=type(e).__name__;record['error']=str(e)
  record['http_ms']=(time.monotonic()-t)*1000
  self.events.append(record);self.expected[key]=value
  return record
 def verify(self,deadline=20):
  """在 deadline 秒内核对最终配置值，记录验证结果。"""
  end=time.monotonic()+deadline;pending=set(range(1,self.c+1));failures={}
  with ThreadPoolExecutor(max_workers=12) as pool:
   while pending:
    self.check();self.sample()
    fs={pool.submit(get_values,36000+i):i for i in pending}
    for f in as_completed(fs):
     i=fs[f]
     try:
      values,text=f.result();missing=[k for k,v in self.expected.items() if values.get(k)!=v]
      (self.out/f'final-c{i:03d}.html').write_text(text,encoding='utf-8')
      if not missing:pending.discard(i)
      else:failures[str(i)]=missing[:4]
     except Exception as e:failures[str(i)]=str(e)
    if not pending:return True,{}
    if time.monotonic()>end:return False,failures
    time.sleep(1)
 def diagnose(self):
  """在启用诊断时通过 jcmd 保存相关 JVM 的内存和线程信息。"""
  self.phase='diagnostics'
  log('diagnostics',directory=self.out.name,jvms=len(self.procs))
  for i,(proc,m) in enumerate(zip(self.procs,self.manifest)):
   if proc.poll() is not None:continue
   commands=[('nmt',['VM.native_memory','summary','scale=KB']),('heap',['GC.heap_info'])]
   if m['label'] in ['s001',f'c{self.c:03d}']:commands+=[('histogram',['GC.class_histogram']),('threads',['Thread.print'])]
   for suffix,cmd in commands:
    try:
     r=subprocess.run([str(JAVA/'jcmd.exe'),str(proc.pid)]+cmd,capture_output=True,timeout=12,creationflags=CREATE)
     (self.out/(m['label']+'-'+suffix+'.txt')).write_bytes(r.stdout+r.stderr)
    except Exception as e:(self.out/(m['label']+'-'+suffix+'.txt')).write_text(str(e))
 def arrivals(self):
  """从接收方日志计算已到达、重复及满足送达时间要求的消息。"""
  submitted={e['seq']:e for e in self.events if e['seq']>=0};received=0;expected=len(submitted)*self.c;lat=[];per=[];dispatch=0;duplicates=0
  pattern=re.compile(r'B'+self.token+r'-Q(\d+)-T(\d+)-K')
  for i in range(1,self.c+1):
   seen=set();text=(self.out/f'c{i:03d}.log').read_text(encoding='utf-8',errors='replace')
   for line in text.splitlines():
    match=pattern.search(line)
    if not match:continue
    seq=int(match.group(1))
    if seq not in submitted:continue
    if seq in seen:
     duplicates+=1;continue
    seen.add(seq)
    if 'DispatchRequestHandler' in line:dispatch+=1
    try:lat.append(datetime.strptime(line[:23],'%Y-%m-%d_%H:%M:%S.%f').replace(tzinfo=timezone.utc).timestamp()*1000-int(match.group(2)))
    except Exception:pass
   received+=len(seen);per.append(dict(client=i,expected=len(submitted),received=len(seen)))
  lat.sort()
  q=lambda x:lat[min(len(lat)-1,int((len(lat)-1)*x))] if lat else None
  within_deadline=sum(0<=x<=1000 for x in lat)
  return dict(expected_deliveries=expected,handler_unique_receipts=received,delivery_ratio=received/expected if expected else 0,duplicate_handler_receipts=duplicates,within_1s_ratio=within_deadline/expected if expected else 0,dispatch_receipts=dispatch,handler_latency_p50_ms=q(.5),handler_latency_p95_ms=q(.95),handler_latency_p99_ms=q(.99),latency_observations=len(lat),per_client=per)
 def run(self):
  """启动实例、施加负载、核对结果并清理进程，返回本轮测量摘要。"""
  result=dict(directory=self.out.name,servers=self.s,clients=self.c,profile=self.args.profile,repeat=self.repeat,result='FAIL',reason=None)
  try:
   log('starting',directory=self.out.name,servers=self.s,clients=self.c,budget_gib=self.args.budget_gib)
   for i in range(1,self.s+1):
    self.start(f's{i:03d}','ripple.server.Main',dict(id=i,address='127.0.0.1',apiPort=31000+i,uiPort=32000+i,storageLocation=f's{i:03d}.db',protocol='hashing',candidateCount=3,divisor=200,nodes=self.nodes))
    time.sleep(.08)
   self.wait_ready([32000+i for i in range(1,self.s+1)])
   self.phase='topology';self.sleep(self.args.settle)
   self.sample(True);result['topology_sample']=self.samples[-1]
   for i in range(1,self.c+1):
    self.start(f'c{i:03d}','ripple.client.Main',dict(address='127.0.0.1',apiPort=35000+i,uiPort=36000+i,storageLocation=f'c{i:03d}.db',nodeSelector='hashing',candidateCount=3,divisor=200,nodes=self.nodes))
    time.sleep(.08)
   self.wait_ready([36000+i for i in range(1,self.c+1)])
   self.phase='subscription'
   with ThreadPoolExecutor(max_workers=8) as pool:
    fs=[pool.submit(http,36000+i,'/Subscription/Add',dict(applicationName='scale-study',key=key),5) for i in range(1,self.c+1) for key in self.keys]
    for f in as_completed(fs):f.result();self.sample()
   self.sleep(3)
   for index,key in enumerate(self.keys):self.publish(key,9000000+index)
   good,detail=self.verify(30)
   if not good:raise RuntimeError('warmup final values missing '+str(detail))
   self.events=[];self.phase='idle';self.sleep(getattr(self.args,'idle_seconds',10))
   self.phase='steady';log('steady',directory=self.out.name,duration=self.args.duration,rate=self.args.rate)
   begin=time.monotonic();seq=0
   while time.monotonic()-begin<self.args.duration:
    due=begin+seq/self.args.rate
    if time.monotonic()<due:self.sleep(due-time.monotonic())
    self.publish(self.keys[seq%len(self.keys)],seq);seq+=1;self.sample()
   measured=time.monotonic()-begin;result['submitted']=seq;result['measured_seconds']=measured;result['actual_submit_rate']=seq/measured
   self.phase='drain';self.sleep(getattr(self.args,'drain_seconds',15));good,detail=self.verify(15);result['final_values_correct']=good;result['final_failures']=detail
   delivery=self.arrivals();result.update(delivery)
   passed=good and delivery['within_1s_ratio']>=getattr(self.args,'delivery_target',.999) and result['actual_submit_rate']>=.95*self.args.rate and all(e['status']=='submitted' for e in self.events)
   result['result']='PASS' if passed else 'FAIL';result['reason']='completed' if passed else 'business delivery, final state, HTTP or offered-rate criterion'
   self.ok=passed
   if self.args.diagnose:self.diagnose()
  except Exception as e:
   result['reason']=str(e);(self.out/'exception.txt').write_text(traceback.format_exc(),encoding='utf-8');log('case_failure',directory=self.out.name,reason=str(e))
   if self.args.diagnose:
    try:self.diagnose()
    except Exception:pass
  finally:
   result['job_peak_commit_bytes']=self.job.peak();result['budget_bytes']=int(self.args.budget_gib*1024**3)
   if self.samples:
    result['peak_sampled_private_bytes']=max(x['private_bytes'] for x in self.samples);steady=[x for x in self.samples if x['phase']=='steady']
    if steady:result['steady_last']=steady[-1]
   (self.out/'events.json').write_text(json.dumps(self.events,indent=2),encoding='utf-8')
   self.job.close()
   for proc in self.procs:
    try:proc.wait(timeout=10)
    except subprocess.TimeoutExpired:proc.kill();proc.wait(timeout=5)
   for h in self.handles:h.close()
   result['cleanup_owned_jvms_exited']=all(p.poll() is not None for p in self.procs)
   result['log_oom_lines']=[]
   for m in self.manifest:
    text=(self.out/(m['label']+'.log')).read_text(encoding='utf-8',errors='replace')
    hits=[line for line in text.splitlines() if any(q in line for q in ['OutOfMemoryError','insufficient memory','Failed to start thread','Cannot allocate memory','Could not reserve enough'])]
    result['log_oom_lines']+=hits[:4]
   # Final persistent state is checked only after all writers have exited.
   if self.expected and len(self.manifest)==self.s+self.c and self.ok:
    persisted={}
    for i in range(1,self.c+1):
     try:
      con=sqlite3.connect(f'file:{(self.out/f"c{i:03d}.db").as_posix()}?mode=ro',uri=True)
      rows=con.execute('SELECT item_key,new_value,last_update FROM message WHERE item_application_name=? ORDER BY last_update',('scale-study',)).fetchall();con.close();latest={row[0]:row[1] for row in rows};persisted[str(i)]=all(latest.get(k)==v for k,v in self.expected.items())
     except Exception:persisted[str(i)]=False
    result['persistent_client_final_values']=persisted
    if not all(persisted.values()):result['result']='FAIL';result['reason']='persisted final values mismatch'
   (self.out/'summary.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
   with (ROOT/'case-summary.jsonl').open('a',encoding='utf-8') as f:f.write(json.dumps(result)+'\n')
   log('finished',**{k:result[k] for k in ['directory','result','reason','job_peak_commit_bytes','cleanup_owned_jvms_exited']})
  return result

def main():
 """解析单独运行规模实验的参数，依次测试指定的规模。"""
 p=argparse.ArgumentParser();p.add_argument('--axis',choices=['server','client'],required=True);p.add_argument('--sizes',required=True);p.add_argument('--fixed',type=int,default=2);p.add_argument('--duration',type=float,default=90);p.add_argument('--settle',type=float,default=20);p.add_argument('--rate',type=float,default=5);p.add_argument('--budget-gib',type=float,default=6);p.add_argument('--profile',choices=['default','cpu2'],default='default');p.add_argument('--repeat',type=int,default=1);p.add_argument('--diagnose',action='store_true');p.add_argument('--continue-after-fail',action='store_true');a=p.parse_args()
 cp=prepare();log('environment',memory=system_memory(),logical_cpus=os.cpu_count(),args=vars(a))
 results=[]
 for size in [int(x) for x in a.sizes.split(',')]:
  for repeat in range(1,a.repeat+1):
   s,c=(size,a.fixed) if a.axis=='server' else (a.fixed,size)
   result=Case(a,s,c,repeat,cp).run();results.append(result)
   if result['result']!='PASS' and not a.continue_after_fail:return
  time.sleep(2)
if __name__=='__main__':main()
