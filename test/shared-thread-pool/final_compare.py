"""在两个独立构建目录中运行真实转发逻辑。每轮保存原始接收时间、JVM 指标及异常。"""
import asyncio, sys, json, subprocess, time, math, re
from pathlib import Path
from compare import decode_message, KERNEL, MIB
HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/'ack-lock'))
from windows_metrics import system_memory, process_memory
ROOT = Path(sys.argv[1]).resolve()

async def trial(v,n,r,mode,profile):
    """按版本 v、目标数 n、轮次 r、负载模式和诊断开关运行一轮，返回实测值。"""
    folder=ROOT/f'{mode}-{profile}-{n}-{r}-{v}'
    folder.mkdir(exist_ok=True)
    servers,seen,errors=[],{},[]
    done={i:asyncio.Event() for i in range(-5,101)}
    accepted=set()
    async def receive(reader,writer):
        """按端口和消息编号核对真实 SYNC 帧，保留每次到达的时间。"""
        port=writer.get_extra_info('sockname')[1]
        try:
            while True:
                size=int.from_bytes(await reader.readexactly(4),'big')
                if not 1<=size<=1048576:raise ValueError(size)
                i=decode_message(await reader.readexactly(size))
                byport=seen.setdefault(i,{})
                if port in byport:errors.append(['duplicate',i,port])
                byport[port]=time.perf_counter()
                if len(byport)==n:done[i].set()
        except asyncio.IncompleteReadError as e:
            if e.partial:errors.append(str(e))
        except ConnectionResetError:pass
        except Exception as e:errors.append(str(e))
        finally:writer.close()
    for _ in range(n):servers.append(await asyncio.start_server(receive,'127.0.0.1',0))
    ports=[str(s.sockets[0].getsockname()[1]) for s in servers]
    lib=ROOT/v
    cp=f"{ROOT};{lib}/ripple-client.jar;{lib}/lib/*"
    opts=['-XX:NativeMemoryTracking=summary'] if profile=='profile' else []
    log=(folder/'stderr.log').open('wb')
    p=await asyncio.create_subprocess_exec('java','-Xms32m','-Xmx192m',*opts,
        '-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',cp,'FinalProbe',v,mode,profile,*ports,
        stdin=-1,stdout=-1,stderr=log,cwd=folder)
    h=KERNEL.OpenProcess(0x410,False,p.pid)
    samples=[]
    async def sample():
        """每隔约 5 毫秒读取一次进程私有提交内存和工作集。"""
        while True:
            samples.append((time.perf_counter(),process_memory(h)))
            if system_memory()['avail_page']<400*MIB:
                p.kill()
                raise RuntimeError('系统提交空间不足')
            await asyncio.sleep(.005)
    async def line(key):
        """读取指定阶段的标记及其数值。"""
        fields=(await asyncio.wait_for(p.stdout.readline(),45)).decode().split()
        if not fields or fields[0]!=key:raise RuntimeError((folder,fields,key))
        return list(map(int,fields[1:]))
    def go():
        """允许 Java 端继续。"""
        p.stdin.write(b'go\n')
    task=None
    try:
        for i in range(-5,0):
            if await line('SEND')!=[i,1]:raise RuntimeError('预热失败')
            await asyncio.wait_for(done[i].wait(),10)
            go()
        await line('READY')
        task=asyncio.create_task(sample())
        await asyncio.sleep(.01)
        begin=t0=time.perf_counter()
        starts={}
        go()
        for i in range(1,101):
            stamp,ok=await line('SEND')
            if stamp!=i:raise RuntimeError('提交顺序异常')
            if ok:accepted.add(i)
            if mode=='paced':
                if ok:await asyncio.wait_for(done[i].wait(),10)
                starts[i]=max(seen[i].values())-t0 if ok else 0
                t0=time.perf_counter()
                go()
        await line('DONE')
        await asyncio.wait_for(asyncio.gather(*(done[i].wait() for i in accepted)),15)
        go()
        peak,started,heap,cpu=await line('END')
        task.cancel()
        samples.append((time.perf_counter(),process_memory(h)))
        jfr=await line('JFR') if opts else []
        if await asyncio.wait_for(p.wait(),20):raise RuntimeError(folder)
        log.close()
        await asyncio.sleep(.05)
        actual=sum(len(a) for i,a in seen.items() if i>0)
        if actual!=len(accepted)*n or errors:raise RuntimeError((folder,actual,errors[:4]))
        (folder/'raw.json').write_text(json.dumps(dict(samples=samples,received=seen,accepted=sorted(accepted),latencies=starts)))
        nmt=[list(map(int,x)) for x in re.findall(r'Thread \(reserved=(\d+)KB, committed=(\d+)KB',(folder/'stderr.log').read_text(errors='replace'))]
        ms=sorted(x*1000 for x in starts.values() if x)
        return dict(version=v,targets=n,repeat=r,mode=mode,diagnostic=profile,accepted=len(accepted),
            rejected=100-len(accepted),received=actual,expected=n*100,errors=len(errors),peak=peak,started=started,
            heap=heap/MIB,cpu=cpu/1e6,private=max(x['private_bytes'] for _,x in samples)/MIB,
            working=max(x['working_set'] for _,x in samples)/MIB,
            p95=ms[math.ceil(.95*len(ms))-1] if ms else None,p99=ms[math.ceil(.99*len(ms))-1] if ms else None,
            elapsed=(max(max(a.values()) for i,a in seen.items() if i>0)-begin)*1000,jfr=jfr,nmt=nmt)
    finally:
        if task:task.cancel()
        if p.returncode is None:
            p.kill()
            await p.wait()
        for s in servers:s.close()
        KERNEL.CloseHandle(__import__("ctypes").c_void_p(h))
        log.close()

async def main():
    """重复三轮配对实验，交替运行顺序，诊断单独运行。"""
    for profile,mode,ns,repeats in [('plain','burst',[1,10,30,50,100,200],3),
            ('plain','paced',[1,10,30,50,100,200],3),('profile','burst',[50,200],1),
            ('profile','paced',[50,200],1),('plain','fixed',[200],3)]:
        for r in range(1,repeats+1):
            for n in ns:
                for v in (['old','new'] if r%2 else ['new','old']):
                    name=f'{mode}-{profile}-{n}-{r}-{v}'
                    if (ROOT/name/'result.json').exists():continue
                    for attempt in range(60):
                        if system_memory()['avail_page']>=950*MIB:break
                        await asyncio.sleep(3)
                    else:raise MemoryError('系统可用提交空间不足，已完成的结果可保留续跑')
                    print(name,flush=True)
                    x=await trial(v,n,r,mode,profile)
                    (ROOT/name/'result.json').write_text(json.dumps(x))
                    print(x,flush=True)
if __name__=='__main__':asyncio.run(main())

