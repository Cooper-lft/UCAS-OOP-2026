"""启动真实 TCP 接收端，驱动 JFR 探针并核对转发消息。"""

import asyncio as a, ctypes as ct, uuid, csv,sys,os
k=ct.windll.kernel32
k.OpenProcess.restype=ct.c_void_p
def private(h):
    """根据 Windows 进程句柄 h 读取私有提交内存，返回 MiB。"""
    buf=(ct.c_size_t*11)()
    if not ct.windll.psapi.GetProcessMemoryInfo(h,ct.byref(buf),ct.sizeof(buf)): raise OSError()
    return buf[9]/1048576
async def run(n,r):
    """运行一轮实验。n 是独立 TCP 接收端数量，r 是轮次，结果保存到 CSV。"""
    seen=set()
    bad=[]
    warm,done=a.Event(),a.Event()
    async def recv(reader,writer):
        """从 reader 解析 TCP 帧，按接收端口和消息 UUID 验证，writer 用于获取端口和关闭连接。"""
        port=writer.get_extra_info('sockname')[1]
        try:
            while True:
                size=int.from_bytes(await reader.readexactly(4),'big')
                data=await reader.readexactly(size)
                pos=1
                fields=[]
                for _ in range(6):
                    length=int.from_bytes(data[pos:pos+4],'big')
                    pos+=4
                    fields.append(data[pos:pos+length])
                    pos+=length
                i=uuid.UUID(fields[1].decode()).int
                if i>100: i-=2**64
                if (port,i) in seen or not (-5<=i<=100 and i!=0) or fields[3:]!=[b'demo',b'key',b'x'*1024]:bad.append(i)
                seen.add((port,i))
                if len(seen)==5*n:warm.set()
                if len(seen)==105*n:done.set()
        except (a.IncompleteReadError,ConnectionResetError): pass
        finally:writer.close()
    servers=[await a.start_server(recv,'127.0.0.1',0) for _ in range(n)]
    ports=[str(s.sockets[0].getsockname()[1]) for s in servers]
    proc=await a.create_subprocess_exec('java','-Xms32m','-Xmx192m','-Dorg.slf4j.simpleLogger.defaultLogLevel=error',f'-Drecording=trial-{n}-{r}.jfr','Probe',*ports,stdin=-1,stdout=-1)
    h=ct.c_void_p(k.OpenProcess(0x410,False,proc.pid))
    async def read(tag):
        """等待 Java 探针在标准输出打印 tag 指定的阶段标记，返回其后的整数指标。"""
        line=(await a.wait_for(proc.stdout.readline(),30)).decode().split()
        if not line or line[0]!=tag: raise ValueError(line)
        return list(map(int,line[1:]))
    try:
        await read('WARM')
        await a.wait_for(warm.wait(),10)
        proc.stdin.write(b'go\n')
        await read('READY')
        values=[private(h)]
        async def sample():
            """在正式发送期间采样进程私有提交内存，直到该轮测量结束。"""
            while True:
                values.append(private(h))
                await a.sleep(.005)
        task=a.create_task(sample())
        proc.stdin.write(b'go\n')
        await read('SENT')
        await a.wait_for(done.wait(),15)
        proc.stdin.write(b'ok\n')
        base,peak,started,h0,h1,ns,cpu=await read('END')
        values.append(private(h))
        task.cancel()
        created,ended,total=await read('JFR')
        if await proc.wait() != 0:
            raise RuntimeError(f'Java 探针退出码为 {proc.returncode}')
        assert not bad and len(seen)==105*n
        row=[n,r,len(seen)-5*n,len(bad),base,peak,started,created,ended,total/max(ended,1)/1e6,h0/2**20,h1/2**20,values[0],max(values),max(values)-values[0],ns/1e6,cpu/1e6,len(values)]
        row=[round(v,3) if type(v)==float else v for v in row]
        print(row,flush=True)
        with open('formal.csv','a',newline='') as f:
            w=csv.writer(f)
            if not f.tell():w.writerow('targets run received bad threads0 peak allStarted workers ended meanLife_ms heap0 heapMax private0 privateMax delta elapsed_ms cpu_ms samples'.split())
            w.writerow(row)

    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        k.CloseHandle(h)
        for s in servers:s.close()
async def main():
    """根据命令行传入的轮次数和目标数列表运行实验。"""
    for r in range(1,int(sys.argv[1])+1):
        for n in map(int,sys.argv[2:]):await run(n,r)
a.run(main())

