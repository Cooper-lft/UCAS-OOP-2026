"""读取 Windows 进程和系统资源指标，并为实验子进程设置内存预算。"""

import ctypes as c,struct
from ctypes import wintypes as w
k=c.WinDLL('kernel32',use_last_error=True); p=c.WinDLL('psapi',use_last_error=True); ip=c.WinDLL('iphlpapi',use_last_error=True); SZ=c.c_size_t
class MS(c.Structure):
 _fields_=[('length',w.DWORD),('load',w.DWORD)]+[(n,c.c_ulonglong) for n in ['total_phys','avail_phys','total_page','avail_page','total_virtual','avail_virtual','avail_extended']]
def system_memory():
 """返回系统物理内存和提交空间等 Windows 指标，以字节为单位。"""
 m=MS();m.length=c.sizeof(m)
 if not k.GlobalMemoryStatusEx(c.byref(m)):raise c.WinError()
 return {n:getattr(m,n) for n,_ in m._fields_}
class PM(c.Structure):
 _fields_=[('cb',w.DWORD),('faults',w.DWORD)]+[(n,SZ) for n in ['peak_working_set','working_set','peak_paged','paged','peak_nonpaged','nonpaged','pagefile','peak_pagefile','private_bytes']]
p.GetProcessMemoryInfo.argtypes=[w.HANDLE,c.POINTER(PM),w.DWORD]
def process_memory(handle):
 """用进程句柄 handle 读取私有提交内存和工作集，返回以字节为单位的字典。"""
 m=PM();m.cb=c.sizeof(m)
 if not p.GetProcessMemoryInfo(w.HANDLE(int(handle)),c.byref(m),m.cb):raise c.WinError()
 return {n:getattr(m,n) for n in ['private_bytes','working_set','peak_working_set']}
class TE(c.Structure):
 _fields_=[('size',w.DWORD),('usage',w.DWORD),('tid',w.DWORD),('pid',w.DWORD),('base',w.LONG),('delta',w.LONG),('flags',w.DWORD)]
k.CreateToolhelp32Snapshot.argtypes=[w.DWORD,w.DWORD];k.CreateToolhelp32Snapshot.restype=w.HANDLE
k.Thread32First.argtypes=[w.HANDLE,c.POINTER(TE)];k.Thread32Next.argtypes=[w.HANDLE,c.POINTER(TE)];k.CloseHandle.argtypes=[w.HANDLE]
def thread_counts(pids):
 """统计 pids 中各进程的系统线程数，返回 PID 到计数的字典。"""
 d=dict.fromkeys(pids,0);h=k.CreateToolhelp32Snapshot(4,0)
 if h==w.HANDLE(-1).value:raise c.WinError()
 try:
  t=TE();t.size=c.sizeof(t);ok=k.Thread32First(h,c.byref(t))
  while ok:
   if t.pid in d:d[t.pid]+=1
   ok=k.Thread32Next(h,c.byref(t))
 finally:k.CloseHandle(h)
 return d
ip.GetExtendedTcpTable.argtypes=[c.c_void_p,c.POINTER(w.DWORD),w.BOOL,w.ULONG,w.ULONG,w.ULONG]
def tcp_counts(pids):
 """统计 pids 中各进程的 TCP 已建立连接数和监听数，返回按 PID 分组的字典。"""
 n=w.DWORD();rc=ip.GetExtendedTcpTable(None,c.byref(n),False,2,5,0)
 if rc not in [0,122]:raise OSError(rc,'TCP sizing')
 b=c.create_string_buffer(n.value);rc=ip.GetExtendedTcpTable(b,c.byref(n),False,2,5,0)
 if rc:raise OSError(rc,'TCP table')
 d={pid:{'established':0,'listen':0} for pid in pids}
 for i in range(struct.unpack_from('<I',b.raw)[0]):
  st,la,lp,ra,rp,pid=struct.unpack_from('<IIIIII',b.raw,4+24*i)
  if pid in d and st in [2,5]:d[pid]['established' if st==5 else 'listen']+=1
 return d
class BL(c.Structure):
 _fields_=[('ptime',c.c_longlong),('jtime',c.c_longlong),('flags',w.DWORD),('minws',SZ),('maxws',SZ),('active',w.DWORD),('affinity',SZ),('priority',w.DWORD),('scheduling',w.DWORD)]
class IO(c.Structure):
 _fields_=[(n,c.c_ulonglong) for n in ['read','write','other','rb','wb','ob']]
class EL(c.Structure):
 _fields_=[('basic',BL),('io',IO),('process_mem',SZ),('job_mem',SZ),('peak_process',SZ),('peak_job',SZ)]
k.CreateJobObjectW.argtypes=[c.c_void_p,w.LPCWSTR];k.CreateJobObjectW.restype=w.HANDLE
k.SetInformationJobObject.argtypes=[w.HANDLE,c.c_int,c.c_void_p,w.DWORD]
k.QueryInformationJobObject.argtypes=[w.HANDLE,c.c_int,c.c_void_p,w.DWORD,c.c_void_p]
k.AssignProcessToJobObject.argtypes=[w.HANDLE,w.HANDLE]
class Job:
 def __init__(self,budget):
  """创建 Windows Job，budget 为整组进程可用的私有提交上限，单位为字节。"""
  self.handle=k.CreateJobObjectW(None,None);v=EL();v.basic.flags=0x2000|0x200;v.job_mem=budget
  if not self.handle or not k.SetInformationJobObject(self.handle,9,c.byref(v),c.sizeof(v)):raise c.WinError()
 def assign(self,proc):
  """将子进程 proc 放入 Job。加入失败时终止该实验子进程并报错。"""
  if not k.AssignProcessToJobObject(self.handle,w.HANDLE(int(proc._handle))):
   e=c.get_last_error();proc.terminate();proc.wait();raise c.WinError(e)
 def peak(self):
  """读取当前 Job 曾达到的提交内存峰值，返回字节数。"""
  v=EL()
  if not k.QueryInformationJobObject(self.handle,9,c.byref(v),c.sizeof(v),None):raise c.WinError()
  return v.peak_job
 def close(self):
  """关闭 Job 句柄，结束仍属于该 Job 的实验进程。"""
  if self.handle:k.CloseHandle(self.handle);self.handle=None
