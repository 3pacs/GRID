"""Portable stdlib-only repository tests; all worker/HTTP/DB boundaries fake.

Historical53 artifact-layout methods remain exact in offline provenance; this
file needs only the declared product paths in a normal repository tree.
"""
from pathlib import Path
import ast,builtins,contextlib,copy,hashlib,io,json,os,runpy,sys,threading,tokenize,types,unittest
from datetime import date,datetime,timezone
from decimal import Decimal
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[1]
SCHED=ROOT/'ingestion/smart_scheduler.py'
OPER=ROOT/'scripts/hermes_operator.py'
def front(text=None):
    raw=SCHED.read_text() if text is None else text
    ns={'__name__':'_test_selected_front'}
    exec(compile(raw[:raw.index('\nimport calendar\n')],str(SCHED),'exec'),ns)
    return types.SimpleNamespace(**ns)
def encode(value):return json.dumps(value,sort_keys=True,separators=(',',':')).encode()
def digest(raw):return hashlib.sha256(raw).hexdigest()

# Version-independent preservation contract: exact ordered names and source lines.
# The digest is anchored to immutable accepted SEC source, not ast.dump output.
_ACCEPTED_SEC_NAMES = ('SecOnlyRefused', '_sec_require', '_sec_outer_clock', '_sec_same_outer', '_sec_bound_saved_receipt', '_sec_terminal_parent', '_sec_json', '_sec_canonical', '_sec_read', '_sec_load', '_sec_transport_evidence', '_sec_diagnostics', '_sec_read_saved_receipt', '_sec_owned_stop_proof', 'run_sec_only_job', '_hermes_sec_cli', '_sec_ftd_latest_published_half', '_sec_ftd_published_halves_since')
_ACCEPTED_SEC_SOURCE_SHA256 = '3963e8caba3b372e8e17044879e1593fa24e600ccc3b0d688fbd615b1660c19c'

def accepted_sec_source_manifest(source):
    lines=source.splitlines(keepends=True)
    decorators=[token.start for token in tokenize.generate_tokens(io.StringIO(source).readline)
                if token.type==tokenize.OP and token.string=='@']
    rows=[]
    for node in ast.parse(source).body:
        if not isinstance(node,(ast.FunctionDef,ast.ClassDef)) or not (
                node.name.startswith('_sec_') or node.name in
                ('SecOnlyRefused','run_sec_only_job','_hermes_sec_cli')):
            continue
        start=node.lineno
        if node.decorator_list:
            first=node.decorator_list[0]
            # Include the leading @ even for @( followed by a multiline expression.
            start=max(line for line,column in decorators
                      if column==node.col_offset and (line,column)<(first.lineno,first.col_offset))
        rows.append([node.name,''.join(lines[start-1:node.end_lineno])])
    return {'schema':'hermes-sec-exact-source-v1','nodes':rows}

def accepted_sec_source_digest(source):
    return digest(json.dumps(accepted_sec_source_manifest(source),
        separators=(',',':'),ensure_ascii=False).encode('utf-8'))

HEADER='Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market'
GOOD=(HEADER+'\n20261013|AAPL|10|1|100|B,Q,N\n20261013|MSFT|20|2|200|B,Q,N\n2\n').encode()

def primitives(driver):
    d=driver
    class Clock:
        def __init__(self):self.now=10.0
        def __call__(self):return self.now
        def utc(self):return datetime(2026,10,15,0,0,tzinfo=timezone.utc)
        def wait(self,n):self.now+=n
    class Cursor:
        def __init__(self,raw):self.raw=raw;self.connection=raw;self.data=[];self.rowcount=-1;self.closed=False
        def execute(self,sql,args):
            v=self.raw.driver;v.sql.append((sql,args));self.data=[]
            if v.execute_error:raise RuntimeError('SYNTHETIC_PRIVATE_DSN_MUST_NOT_EXPORT')
            if sql==d.ROLE_SQL:self.data=[v.role_override or (self.raw.role,'syntheticdb',False,False,False,False)]
            elif sql==d.SOURCE_SQL:self.data=[(7,'FINRA_SHORT_VOLUME')]
            elif sql==d.TABLE_SQL:self.data=[(123 if args[0]=='raw_series' else 124,'r',False,False)]
            elif sql in (d.TRIGGER_SQL,d.UNIQUE_SQL):self.data=[]
            elif sql==d.READ_SQL:
                if self.raw.read and v.fail_after and v.committed:raise RuntimeError('AFTER_READ_FAILED')
                self.data=list(v.stored)
            elif sql==d.LOCK_SQL:pass
            elif sql==d.INSERT_SQL:
                self.rowcount=v.count
                sid,source_id,obs,value,payload=args
                self.raw.pending.append((sid,obs,Decimal(str(value)),'SUCCESS',datetime(2026,10,15,tzinfo=timezone.utc),json.loads(payload),source_id))
            else:raise AssertionError('UNEXPECTED_SQL')
        def fetchmany(self,n):out=self.data[:n];self.data=self.data[n:];return out
        def close(self):
            self.closed=True
            if self.raw.driver.cursor_close_error:raise RuntimeError('CURSOR_CLOSE_FAILED')
    class Raw:
        def __init__(self,driver,read):self.driver=driver;self.read=read;self.role='read_role' if read else 'write_role';self.pending=[];self.closed=False;self.rolled=False
        def set_session(self,**kw):
            assert kw=={'readonly':self.read,'autocommit':False,'isolation_level':'REPEATABLE READ'}
            if self.driver.enter_error:raise RuntimeError('POST_CONNECT_INIT_FAILED')
        def cursor(self):
            self.cur=Cursor(self);return self.cur
        def commit(self):
            self.driver.stored.extend(self.pending);self.pending=[];self.driver.committed=True
            if self.driver.commit_error:raise RuntimeError('SYNTHETIC_PRIVATE_DSN_MUST_NOT_EXPORT')
        def rollback(self):self.pending=[];self.rolled=True
        def close(self):self.closed=True
    class Driver:
        def __init__(self):
            self.count=1;self.commit_error=False;self.execute_error=False;self.enter_error=False;self.cursor_close_error=False;self.fail_after=False
            self.stored=[];self.raws=[];self.sql=[];self.committed=False;self.role_override=None
        def connect(self,dsn,**kw):
            assert kw['connect_timeout']==5 and 'statement_timeout=5000' in kw['options']
            r=Raw(self,dsn=='SYNTHETIC_READ');self.raws.append(r);return r
    class Response:
        def __init__(self,data,status=200,clock=None,late=False):self.data=data;self.status=status;self.encoding=None;self.closed=False;self.clock=clock;self.late=late
        def read(self,n):
            if self.late:self.clock.now=1000
            out=self.data[:n];self.data=self.data[n:];return out
        def close(self):self.closed=True
    class Exchange:
        def __init__(self,data=GOOD,status=200,clock=None,late=False):self.data=data;self.status=status;self.calls=[];self.clock=clock;self.late=late
        def __call__(self,url,deadline,cap):
            self.calls.append((url,deadline,cap));self.response=Response(self.data,self.status,self.clock,self.late);return self.response
    class ParentHandle:
        def __init__(self,owner,receipt,code=0):self.owner=owner;self.identity=(self,1);self.output=d.canonical(receipt).encode();self.code=code;self.closed=False
        def poll(self):return self.code
        def reap(self,code):return code==self.code
        def signal(self,kind):self.code=-15;return True
        def capture_complete(self):
            if not hasattr(self,'streams'):self.streams=[io.BytesIO(self.output),io.BytesIO()];self.eofs=[False,False]
            for index,stream in enumerate(self.streams):
                if not self.eofs[index] and stream.read(65536)==b'':self.eofs[index]=True
            return all(self.eofs)
        def close(self):self.closed=True;return True
    return types.SimpleNamespace(**locals())

class WorkflowRuntime:
    """Only process/resource/transport/DB boundaries are fake."""
    injected=True
    def __init__(self,driver, *, faults=()):
        self.driver=driver;self.p=primitives(driver);self.c=self.p.Clock()
        self.clock=self.c;self.utc=self.c.utc;self.wait=self.c.wait
        self.faults=list(faults);self.events=[];self.saved=[];self.children=[]
        self.closed=[];self.spent=False;self.launches=0;self.db_drivers=[]
        self.hook=None
    def consume_workflow(self,packet,workflow_id):
        self.events.append(('consume',workflow_id))
        if self.spent:raise self.driver.Refused('ALREADY_CONSUMED')
        self.spent=True
        if self.hook:self.hook('consume',packet)
        return True
    def preflight(self,packet):
        self.events.append(('preflight',packet['call']['call_id']))
        if self.hook:self.hook('preflight',packet)
        return object()
    def launch(self,context,bound):
        self.launches+=1;packet=json.loads(bound);self.events.append(('launch',packet['call']['call_id']))
        fault=self.faults[self.launches-1] if self.launches<=len(self.faults) else 'ok'
        db=self.p.Driver();self.db_drivers.append(db)
        if fault=='commit_unknown':db.commit_error=True
        if fault=='db_unavailable':db.enter_error=True
        exchange=self.p.Exchange(status=503 if fault=='503' else 200,clock=self.c)
        if fault in ('timeout','connection'):
            def exchange(*a):
                if fault=='timeout':raise TimeoutError('SYNTHETIC_SECRET')
                raise ConnectionError('SYNTHETIC_SECRET')
        if fault=='malformed_body':exchange=self.p.Exchange(data=b'bad',clock=self.c)
        if fault=='empty':exchange=self.p.Exchange(data=(self.p.GOOD.split(b'\n')[0]+b'\n0\n'),clock=self.c)
        child=self.driver.execute_worker(packet,producer=self.driver.load_bound_producer(
            (ROOT/'ingestion/altdata/finra_short_volume.py').read_bytes()),backend=self.driver.DBAPIBackend(
                db,'SYNTHETIC_WRITE','SYNTHETIC_READ'),exchange=exchange,
            clock=self.clock,utc=self.utc)
        if fault=='ack_without_effects':
            child['effects'].update(db_started=False,write_bearing=False,commit_attempted=False)
        handle=self.p.ParentHandle(context,child)
        if fault=='malformed_receipt':handle.output=b'{bad'
        if fault=='missing_eof':handle.capture_complete=lambda:False
        if fault=='reap_unknown':handle.reap=lambda code:False
        if fault=='wrong_child':
            child['binding']['call_id']='00000000-0000-0000-0000-000000000000'
            handle.output=self.driver.canonical(child).encode()
        if fault=='close_failed':
            def fail_close():raise self.driver.Refused('CLOSE_FAILED')
            handle.close=fail_close
        if self.hook:self.hook('launch',packet)
        self.children.append(child);return handle
    def persist(self,context,call_id,receipt):
        self.events.append(('persist',call_id));self.saved.append(copy.deepcopy(receipt))
        if self.hook:self.hook('persist',receipt)
    def close(self,context):
        self.events.append(('close',));self.closed.append(context)
        if self.hook:self.hook('close',context)

def admission(driver,driver_path,producer_path,driver_sha):
    call=driver.asdict(driver.Call('12345678-1234-4234-8234-123456789abc',
        '2026-10-15','2026-10-15T23:59:59Z',10.,7))
    for key in ('call_id','day','cutoff_utc','t0'):call[key]=None
    import hashlib
    empty=hashlib.sha256(driver.canonical([]).encode()).hexdigest()
    return {'schema':'finra-selected-workflow-admission-v2','status':'ADMITTED',
      'workflow_id':'12345678-1234-4234-8234-123456789abc',
      'issued_utc':'2026-10-15T00:00:00Z','expires_utc':'2026-10-22T00:00:00Z',
      'call':call,'caps':driver.asdict(driver.Caps()),'workflow_caps':dict(driver.WORKFLOW_CAPS),
      'runtime':{'python':'/synthetic/python','python_sha256':'1'*64,
         'driver':str(driver_path),'driver_sha256':driver_sha,'producer':str(producer_path),
         'driver_package':{},'cgroup':{},'receipt_root':{}},
      'db_plan':{'database':'syntheticdb','read_role':'read_role','write_role':'write_role',
         'table_oid':123,'catalog_oid':124,'trigger_sha256':empty,'unique_sha256':empty}}


def finra_selection(module):
    return {'schema':'hermes-finra-selected-v1','base':module._FINRA_SELECTED_BASE,
            'source':'finra_short_volume','module':'ingestion.altdata.finra_short_volume',
            'class':'FINRAShortVolumePuller','method':'pull',
            'kwargs':{'trade_date':'2026-10-13',
                      'url':'https://cdn.finra.org/equity/regsho/daily/CNMSshvol20261013.txt',
                      'market_prefix':'CNMS','dry_run':False},
            'artifacts':{key:{'path':'/synthetic/'+key,'sha256':'0'*64}
                         for key in ('driver','producer')},
            'workflow_admission':{'path':'/synthetic/admission','sha256':'1'*64}}

class FinraEntryTests(unittest.TestCase):
    def test_exact_selection_and_scope_refusals_are_before_reads(self):
        m=front();s=finra_selection(m);raw=encode(s)
        self.assertEqual(m._finra_selection(raw,digest(raw)),s)
        for key,value in [('source','sec_xbrl_shares'),('method','pull_recent'),
                          ('extra',True),('base','other')]:
            bad=copy.deepcopy(s);bad[key]=value;raw=encode(bad);reads=[]
            with self.assertRaises(m.FinraSelectedRefused):m._finra_selection(raw,digest(raw))
            r=m.run_finra_selected_job(raw,digest(raw),entry_origin=1.,clock=lambda:1.,
                                      read_bytes=lambda *a:reads.append(a))
            self.assertEqual(r['status'],'REFUSED');self.assertEqual(reads,[])
            self.assertEqual(r['driver_invocations'],0)
        for key,value in [('dry_run',0),('trade_date','2026-10-14'),
                          ('url','https://OTHER/secret'),('extra',True)]:
            bad=copy.deepcopy(s);bad['kwargs'][key]=value;raw=encode(bad)
            with self.assertRaises(m.FinraSelectedRefused):m._finra_selection(raw,digest(raw))

    def test_clock_types_sticky_failure_and_original_bound(self):
        for origin in (None,True,1,float('nan'),float('inf')):
            m=front()
            with self.assertRaises(m.FinraSelectedRefused):m._finra_clock(origin,lambda:1.)
        for values in ([1.,True,2.],[1.,float('nan'),2.],[1.,.9,2.],[1.,451.,2.]):
            m=front();it=iter(values);observe=m._finra_clock(1.,lambda:next(it))
            with self.assertRaises(m.FinraSelectedRefused):observe()
            with self.assertRaises(m.FinraSelectedRefused):observe()
        m=front();it=iter([1.,450.999]);observe=m._finra_clock(1.,lambda:next(it))
        self.assertEqual(observe(),450.999)

    def test_actual_reader_rebinding_during_callback_is_refused(self):
        m=front();runtime=types.SimpleNamespace()
        def reader():runtime.clock=lambda:1.;return 1.
        runtime.clock=reader
        with self.assertRaises(m.FinraSelectedRefused):m._finra_clock(1.,reader,runtime)

    def test_malformed_selection_and_hostile_exception_never_render_raw_strings(self):
        m=front()
        for raw,pin in [(b'{"source":1,"source":2}',None),(b'{"x":NaN}',None),
                        (b'{}','0'*64),(b'['*65537,None)]:
            r=m.run_finra_selected_job(raw,digest(raw) if pin is None else pin,
                                      entry_origin=1.,clock=lambda:1.)
            self.assertEqual(r['status'],'REFUSED');self.assertEqual(r['driver_invocations'],0)
        class Hostile(m.FinraSelectedRefused):
            def __str__(self):raise AssertionError('raw secret must never be rendered')
        def clock():raise Hostile('postgres://SECRET')
        raw=encode(finra_selection(m));r=m.run_finra_selected_job(raw,digest(raw),entry_origin=1.,clock=clock)
        self.assertEqual(r['code'],'UNKNOWN_FAILURE');self.assertNotIn('SECRET',json.dumps(r))

    def test_operator_finra_early_dispatch_blocks_broad_startup(self):
        # os.getenv, os.chdir and __import__ are patched for the whole process, but
        # only the operator's own thread is under test. config.py starts a git-sink
        # Timer in every test process whose _git() reads two env vars per call, so
        # counting other threads' calls failed this test with ['getenv','getenv']
        # at random (GRID#1399). Other threads get the real function.
        original=builtins.__import__;real_getenv=os.getenv;real_chdir=os.chdir
        effects=[];owner=threading.get_ident()
        def imp(name,*a,**k):
            if threading.get_ident()==owner and name.split('.')[0] in ('loguru','sqlalchemy','config','ingestion','orchestration'):
                effects.append(name);raise RuntimeError('forbidden broad import')
            return original(name,*a,**k)
        def getenv(*a,**k):
            if threading.get_ident()!=owner:return real_getenv(*a,**k)
            effects.append('getenv')
        def chdir(*a,**k):
            if threading.get_ident()!=owner:return real_chdir(*a,**k)
            effects.append('chdir')
        for flags in (['--finra-unknown'],['--finra-only','--sec-only']):
            with patch.object(sys,'argv',[str(OPER),*flags]),patch('os.chdir',side_effect=chdir),patch('os.getenv',side_effect=getenv),patch.object(builtins,'__import__',imp),contextlib.redirect_stdout(io.StringIO()):
                try:runpy.run_path(str(OPER),run_name='__main__')
                except BaseException as exc:code=exc.code if type(exc) is SystemExit else None
                else:code=None
            self.assertEqual(code,2);self.assertEqual(effects,[])

    def test_finra_cli_branch_never_loads_broad_scheduler(self):
        ns={'__name__':'__hermes_finra_only__','HERMES_FINRA_ONLY_ARGS':['--finra-only'],
            'HERMES_FINRA_ENTRY_ORIGIN':1.,'HERMES_FINRA_CLOCK':lambda:1.}
        with contextlib.redirect_stdout(io.StringIO()) as out:
            with self.assertRaises(SystemExit) as caught:exec(compile(SCHED.read_text(),str(SCHED),'exec'),ns)
        self.assertEqual(caught.exception.code,2)
        self.assertEqual(json.loads(out.getvalue())['driver_invocations'],0)
        self.assertNotIn('SmartScheduler',ns)

class FinraCompositionHarness:
    def __init__(self, *, faults=()):
        fixtures=types.SimpleNamespace(WorkflowRuntime=WorkflowRuntime,admission=admission)
        self.m=front();self.ns=self.m.run_finra_selected_job.__globals__
        self.driver_path=str(ROOT/'scripts/finra_occurrence_driver.py')
        self.producer_path=str(ROOT/'ingestion/altdata/finra_short_volume.py')
        self.files={self.driver_path:Path(self.driver_path).read_bytes(),
                    self.producer_path:Path(self.producer_path).read_bytes()}
        self.driver=self.m._sec_load(self.driver_path,self.files[self.driver_path],
                                     self.m._FINRA_SELECTED_PINS['driver'])
        self.runtime=fixtures.WorkflowRuntime(self.driver,faults=faults)
        self.packet=fixtures.admission(self.driver,self.driver_path,self.producer_path,
                                      self.m._FINRA_SELECTED_PINS['driver'])
        self.selection=finra_selection(self.m)
        self.selection['artifacts']={role:{'path':path,'sha256':digest(self.files[path])}
                                    for role,path in [('driver',self.driver_path),('producer',self.producer_path)]}
        self.reads=[];self.constructors=0;self.result=None
    def prepare(self):
        raw=encode(self.packet);self.files['/synthetic/admission']=raw
        self.selection['workflow_admission']={'path':'/synthetic/admission','sha256':digest(raw)}
    def read(self,path,cap):
        self.reads.append(path);return self.files[path]
    def factory(self):self.constructors+=1;return self.runtime
    def run(self, *, injected=False):
        self.prepare();raw=encode(self.selection)
        self.result=self.m.run_finra_selected_job(raw,digest(raw),entry_origin=10.,
            clock=self.runtime.clock,read_bytes=self.read,
            **({'runtime':self.runtime} if injected else {'native_factory':self.factory}))
        return self.result

class FinraCompositionTests(unittest.TestCase):
    def test_aggregate_ack_cannot_promote_exhausted_or_unknown_attempt(self):
        for faults in (['timeout','connection','503'],['malformed_receipt'],['commit_unknown']):
            with self.subTest(faults=faults):
                h=FinraCompositionHarness(faults=faults);load=h.ns['_sec_load']
                def changed(*a):
                    module=load(*a);run=module.run_selected_workflow
                    def corrupt(*args,**kwargs):
                        result=run(*args,**kwargs)
                        result.update(transaction_ack='ACKNOWLEDGED',committed_rows=2,
                                      after={'row_count':2,'rows':[]})
                        return result
                    module.run_selected_workflow=corrupt;return module
                h.ns['_sec_load']=changed;r=h.run()
                self.assertEqual(r['status'],'UNKNOWN');self.assertIsNone(r['workflow'])
                self.assertEqual(r['commit'],'UNKNOWN');self.assertEqual(r['driver_invocations'],1)

    def test_ack_child_with_no_commit_effects_is_unknown_and_never_retried(self):
        h=FinraCompositionHarness(faults=['ack_without_effects','ok']);r=h.run()
        self.assertEqual(r['status'],'UNKNOWN');self.assertEqual(h.runtime.launches,1)
        self.assertTrue(h.runtime.db_drivers[0].committed)
        self.assertEqual(r['commit'],'UNKNOWN');self.assertFalse(r['workload_success'])

    def test_actual_operator_cli_to_driver_constructor_with_only_boundary_projection(self):
        h=FinraCompositionHarness();h.prepare()
        raw=encode(h.selection);path='/synthetic/selection';h.files[path]=raw
        args=['--finra-only','--finra-selection',path,'--finra-selection-sha256',digest(raw)]
        original_load=h.ns['_sec_load'];h.ns['_sec_read']=h.read
        def load(*a):
            module=original_load(*a)
            module.NativeRuntime=h.factory  # only the native boundary is fake
            return module
        h.ns['_sec_load']=load
        def loader(path,run_name,init_globals):
            self.assertEqual(Path(path),SCHED);self.assertEqual(run_name,'__hermes_finra_only__')
            self.assertEqual(init_globals['HERMES_FINRA_ENTRY_ORIGIN'],10.)
            code=h.m._hermes_finra_cli(init_globals['HERMES_FINRA_ONLY_ARGS'],
                entry_origin=init_globals['HERMES_FINRA_ENTRY_ORIGIN'],
                clock=init_globals['HERMES_FINRA_CLOCK'])
            raise SystemExit(code)
        actual_run_path=runpy.run_path
        with patch.object(sys,'argv',[str(OPER),*args]),patch('time.monotonic',h.runtime.clock),patch.object(runpy,'run_path',loader),patch('os.chdir',side_effect=AssertionError('broad startup')),contextlib.redirect_stdout(io.StringIO()) as out:
            with self.assertRaises(SystemExit) as caught:actual_run_path(str(OPER),run_name='__main__')
        self.assertEqual(caught.exception.code,0);r=json.loads(out.getvalue())
        self.assertEqual(r['status'],'COMPLETE');self.assertEqual(r['driver_invocations'],1)
        self.assertEqual(h.constructors,1);self.assertEqual(h.runtime.launches,1)
        self.assertEqual(r['workflow']['frame']['origin'],10.)

    def test_actual_selected_constructor_driver_worker_producer_and_pending_final(self):
        h=FinraCompositionHarness();r=h.run()
        self.assertEqual(r['status'],'COMPLETE');self.assertEqual(r['driver_invocations'],1)
        self.assertEqual(h.constructors,1);self.assertEqual(h.runtime.launches,1)
        self.assertTrue(h.runtime.spent);self.assertEqual(len(h.runtime.db_drivers),1)
        self.assertTrue(h.runtime.db_drivers[0].committed)
        self.assertEqual(r['workflow']['frame']['origin'],10.)
        self.assertEqual(r['workflow']['frame']['end'],460.)
        self.assertEqual(r['workflow']['observed_transaction_ack'],'ACKNOWLEDGED')
        self.assertEqual(r['workflow']['observed_committed_rows'],2)
        self.assertEqual(r['workflow']['db_write_bearing_attempts'],1)
        self.assertEqual(h.runtime.saved[0]['parent_finalization']['state'],'PENDING_AT_PERSIST')
        self.assertFalse(r['native_accepted']);self.assertFalse(r['live_qualified'])
        self.assertFalse(r['workload_success']);self.assertEqual(r['commit'],'UNKNOWN')
        self.assertEqual(r['workflow']['actual_usage']['wire_gets'],'UNKNOWN')
        self.assertNotIn('finra:short_volume',json.dumps(r))

    def test_three_safe_pre_db_transients_are_driver_owned_and_exhausted(self):
        h=FinraCompositionHarness(faults=['timeout','connection','503']);r=h.run()
        self.assertEqual(r['status'],'EXHAUSTED');self.assertEqual(r['driver_invocations'],1)
        self.assertEqual(h.runtime.launches,3);self.assertEqual(h.constructors,1)
        w=r['workflow'];self.assertEqual(w['reservations'],{'gets':3,'body_bytes':25165824,'http_seconds':135})
        self.assertEqual(w['actual_usage']['exchange_calls'],3)
        self.assertEqual(w['db_write_bearing_attempts'],0)
        self.assertTrue(all(not d.raws for d in h.runtime.db_drivers))
        self.assertEqual(len({a['attempt_id'] for a in w['attempts']}),3)
        self.assertTrue(all(a['state']=='RETRYABLE' for a in w['attempts']))
        self.assertTrue(all(a['stdout_eof'] and a['stderr_eof'] and a['cleanup_closed'] for a in w['attempts']))
        self.assertTrue(all(a['stop_end']<=460. for a in w['attempts']))

    def test_pre_db_transient_then_success_stops_at_first_db_bearing_attempt(self):
        h=FinraCompositionHarness(faults=['503','ok','ok']);r=h.run(injected=True)
        self.assertEqual(r['status'],'COMPLETE');self.assertEqual(h.runtime.launches,2)
        self.assertEqual(r['workflow']['db_write_bearing_attempts'],1)
        self.assertFalse(h.runtime.db_drivers[0].raws);self.assertTrue(h.runtime.db_drivers[1].committed)
        self.assertEqual(r['driver_invocations'],1);self.assertEqual(h.constructors,0)

    def test_unknown_commit_receipt_reap_eof_and_close_never_retry(self):
        for fault in ('commit_unknown','malformed_receipt','wrong_child','reap_unknown','missing_eof','close_failed'):
            with self.subTest(fault=fault):
                h=FinraCompositionHarness(faults=[fault,'ok']);r=h.run()
                self.assertEqual(r['status'],'UNKNOWN');self.assertEqual(h.runtime.launches,1)
                self.assertEqual(r['driver_invocations'],1);self.assertTrue(h.runtime.spent)
                self.assertEqual(r['commit'],'UNKNOWN');self.assertFalse(r['workload_success'])
                self.assertNotIn('SYNTHETIC_SECRET',json.dumps(r))

    def test_terminal_parser_or_db_init_failure_never_spends_retry_allowance(self):
        for fault in ('malformed_body','db_unavailable'):
            with self.subTest(fault=fault):
                h=FinraCompositionHarness(faults=[fault,'ok']);r=h.run()
                self.assertEqual(r['status'],'TERMINAL');self.assertEqual(h.runtime.launches,1)
                self.assertEqual(r['workflow']['reservations']['gets'],1)
                self.assertFalse(any(d.committed for d in h.runtime.db_drivers))

    def test_expiry_static_identity_and_caps_refuse_before_constructor(self):
        changes=[('expires_utc','2026-10-15Z'),('expires_utc','2026-10-15T00:01:00Z'),
                 ('expires_utc','2026-10-23T00:00:00Z'),('issued_utc','2026-10-16T00:00:00Z')]
        for key,value in changes:
            h=FinraCompositionHarness();h.packet[key]=value;r=h.run()
            self.assertNotEqual(r['status'],'COMPLETE');self.assertEqual(h.runtime.launches,0)
            if value=='2026-10-15Z' or value=='2026-10-23T00:00:00Z':self.assertEqual(h.constructors,0)
            self.assertFalse(h.runtime.spent)
        for section,key,value in [('caps','body',True),('workflow_caps','attempts',4),
                                  ('runtime','producer','/other/producer'),('call','dry_run',0)]:
            h=FinraCompositionHarness();h.packet[section][key]=value;r=h.run()
            self.assertEqual(h.constructors,0);self.assertEqual(h.runtime.launches,0)

    def test_single_use_latch_and_no_budget_reset_after_slow_preparation(self):
        h=FinraCompositionHarness();first=h.run();self.assertEqual(first['status'],'COMPLETE')
        second=h.run();self.assertEqual(second['code'],'CALLER_ALREADY_CONSUMED')
        self.assertEqual(h.runtime.launches,1);self.assertEqual(h.constructors,1)
        h=FinraCompositionHarness();read=h.read
        def late(*a):h.runtime.c.now=461.;return read(*a)
        h.read=late;r=h.run();self.assertEqual(r['status'],'REFUSED')
        self.assertEqual(h.constructors,0);self.assertEqual(h.runtime.launches,0)

    def test_callback_clock_rebinding_and_expired_entry_never_launch(self):
        h=FinraCompositionHarness();read=h.read
        def rebound(*a):h.runtime.clock=lambda:10.;return read(*a)
        h.read=rebound;r=h.run(injected=True);self.assertEqual(r['status'],'REFUSED')
        self.assertEqual(h.constructors,0);self.assertEqual(h.runtime.launches,0)
        h=FinraCompositionHarness()
        h.runtime.hook=lambda stage,p: setattr(h.runtime,'clock',lambda:10.) if stage=='consume' else None
        r=h.run();self.assertEqual(r['status'],'UNKNOWN');self.assertEqual(h.runtime.launches,0)
        self.assertTrue(h.runtime.spent);self.assertEqual(r['driver_invocations'],1)

    def test_utc_callback_cannot_admit_preflight_after_original_deadline(self):
        h=FinraCompositionHarness();utc=h.runtime.utc;calls=0
        def wall():
            nonlocal calls
            calls+=1
            if calls==6:h.runtime.c.now=461.
            return utc()
        h.runtime.utc=wall;r=h.run()
        self.assertEqual(r['status'],'UNKNOWN');self.assertEqual(h.runtime.launches,0)
        self.assertEqual([e for e in h.runtime.events if e[0]=='preflight'],[])

    def test_source_admission_pins_and_path_identity_before_constructor(self):
        for role in ('driver','producer'):
            h=FinraCompositionHarness();path=h.selection['artifacts'][role]['path'];h.files[path]+=b'\n# changed after selection pin\n'
            r=h.run();self.assertEqual(r['code'],'SOURCE_PIN');self.assertEqual(h.constructors,0)
            self.assertEqual(h.runtime.launches,0)
        h=FinraCompositionHarness();h.packet['runtime']['driver_sha256']='0'*64
        r=h.run();self.assertEqual(r['code'],'ADMISSION_BINDING');self.assertEqual(h.constructors,0)

    def test_producer_content_drift_refuses_before_constructor(self):
        h=FinraCompositionHarness();path=h.selection['artifacts']['producer']['path']
        h.files[path]+=b'\n# byte drift, still syntactically valid\n'
        r=h.run();self.assertEqual(r['status'],'REFUSED');self.assertEqual(r['code'],'SOURCE_PIN')
        self.assertEqual(h.constructors,0);self.assertEqual(h.runtime.launches,0)

    def test_post_validator_result_mutation_is_unknown_without_raw_export(self):
        h=FinraCompositionHarness();load=h.ns['_sec_load']
        def changed(*a):
            module=load(*a);validate=module.validate_selected_result;calls=0
            def mutate(result,*args):
                nonlocal calls
                calls+=1;value=validate(result,*args)
                if calls==2:result['after']='SECRET_POST_VALIDATOR_CHANGE'
                return value
            module.validate_selected_result=mutate;return module
        h.ns['_sec_load']=changed;r=h.run()
        self.assertEqual(r['status'],'UNKNOWN');self.assertEqual(r['code'],'RESULT_MUTATED')
        self.assertEqual(h.runtime.launches,1);self.assertEqual(r['commit'],'UNKNOWN')
        self.assertNotIn('SECRET',json.dumps(r))

    def test_typed_aggregate_and_original_frame_faults_cannot_be_promoted(self):
        for field,value in [('reservations',{'gets':True,'body_bytes':8388608,'http_seconds':45}),
                            ('actual_usage',{'exchange_calls':True,'body_bytes':0,'http_seconds':0.,'wire_gets':'UNKNOWN'}),
                            ('db_write_bearing_attempts',True),('native_accepted',True)]:
            h=FinraCompositionHarness();load=h.ns['_sec_load']
            def changed(*a):
                module=load(*a);run=module.run_selected_workflow
                def mutate(*args,**kwargs):
                    result=run(*args,**kwargs);result[field]=value;return result
                module.run_selected_workflow=mutate;return module
            h.ns['_sec_load']=changed;r=h.run()
            self.assertEqual(r['status'],'UNKNOWN');self.assertEqual(h.runtime.launches,1)
            self.assertFalse(r['native_accepted']);self.assertIsNone(r['workflow'])


# PR806's independently reviewed adapter delta is the sole allowed change to
# this historical default-tail snapshot. Reverse its exact source text before
# checking the original pin; altered guards/provenance or unrelated edits fail.
_PRE_PR806_OPTIONS_METHODS = '    def __init__(self, db_engine: Engine) -> None:\n        from ingestion.options import OptionsPuller\n\n        self._puller = OptionsPuller(db_engine=db_engine)\n\n    def pull(self, should_continue: Any = None) -> dict[str, Any]:\n        return self._puller.pull_all(\n            should_continue=should_continue, capture_source="smart_scheduler",\n        ).summary\n'
_PR806_OPTIONS_METHODS = '    def __init__(self, db_engine: Engine) -> None:\n        # Do not construct the puller (which resolves catalog identity) until\n        # the secondary-writer policy has allowed a real attempt.\n        self._engine = db_engine\n        self._puller = None\n\n    def pull(self, should_continue: Any = None) -> dict[str, Any]:\n        from ingestion.options import OptionsPuller, automatic_options_capture_guard\n\n        guarded = automatic_options_capture_guard(getattr(self, "_engine", None))\n        if guarded is not None:\n            return guarded\n        if self._puller is None:\n            self._puller = OptionsPuller(db_engine=self._engine)\n        return self._puller.pull_all(\n            should_continue=should_continue, capture_source="smart_scheduler",\n        ).summary\n'
# PR1331 (schwab-mode tail budget, 2026-11-21) changes only the options adapter's pull
# method: a schwab-only deadline_at pass-through and its comment. Reverse that exact text
# to the PR806 method first; any other edit to it fails as PR1331_OPTIONS_DELTA_CHANGED.
_PR806_OPTIONS_PULL = _PR806_OPTIONS_METHODS[_PR806_OPTIONS_METHODS.index("    def pull("):]
_PR1331_OPTIONS_PULL = '    def pull(self, should_continue: Any = None, deadline_at: float | None = None) -> dict[str, Any]:\n        import os\n\n        from ingestion.options import OptionsPuller, automatic_options_capture_guard\n\n        guarded = automatic_options_capture_guard(getattr(self, "_engine", None))\n        if guarded is not None:\n            return guarded\n        if self._puller is None:\n            self._puller = OptionsPuller(db_engine=self._engine)\n        # Schwab mode (PR1331, 2026-11-21): a full run (~80 Schwab calls plus ~960 Yahoo requests\n        # at >= 1 s, ~19 min) does not fit this job\'s 840 s window. timeout_s stays 900: at 1,500 s\n        # the smart_ingestion step in scripts/hermes_operator.py (TICK_TIME_BUDGET_S + timeout_s + 60,\n        # 1260 s, pinned by tests/test_hermes_timeout_budgets.py) would have to grow to 1,860 s and\n        # hold every later Hermes step up to 31 min on each options run and 30-min PARTIAL retry,\n        # or abandon a cooperating capture as an orphaned thread. Instead this passes deadline_at so\n        # the run\'s Yahoo budget fits the time left, and options_schwab.TailCursor resumes the next\n        # run where this one stopped. Every other provider gets exactly the call it got before; the\n        # environment check comes first, so none of them even imports the selector here.\n        schwab_only: dict[str, Any] = {}\n        if (deadline_at is not None\n                and os.getenv("GRID_OPTIONS_PRIMARY_PROVIDER", "").strip().lower() == "schwab"):\n            from ingestion.options import options_primary_provider\n\n            if options_primary_provider() == "schwab":\n                schwab_only["deadline_at"] = deadline_at\n        return self._puller.pull_all(\n            should_continue=should_continue, capture_source="smart_scheduler", **schwab_only,\n        ).summary\n'

def scheduler_tail_before_reviewed_options_delta(source):
    tail = source.split('\nimport calendar\n', 1)[1]
    assert tail.count(_PR1331_OPTIONS_PULL) == 1, 'PR1331_OPTIONS_DELTA_CHANGED'
    tail = tail.replace(_PR1331_OPTIONS_PULL, _PR806_OPTIONS_PULL, 1)
    assert tail.count(_PR806_OPTIONS_METHODS) == 1, 'PR806_OPTIONS_DELTA_CHANGED'
    # The separately reviewed backlog fix changes exactly this one reporting
    # line. Reverse only that exact occurrence before applying the historical
    # pin, so all other scheduler and SEC guards remain protected.
    reviewed = '        summary["still_due"] = [p["name"] for p in due[summary["ran"]:]]\n'
    historical = '        summary["still_due"] = [p["name"] for p in due[MAX_PULLERS_PER_TICK:]]\n'
    assert tail.count(reviewed) == 1, 'REVIEWED_BACKLOG_DELTA_CHANGED'
    return tail.replace(_PR806_OPTIONS_METHODS, _PRE_PR806_OPTIONS_METHODS, 1).replace(reviewed, historical, 1)


# Reverse only the two reviewed resolver count log lines. The original tail
# digest still guards every other byte, including operators and SEC controls.
_REVIEWED_OPERATOR_RESOLUTION_LOGS = (
    ('            "Resolution completed with {e} worker error(s) \u2014 inserted count={r} (None means unknown), "\n',
     '            "Resolution completed with {e} worker error(s) \u2014 resolved={r}, "\n'),
    ('        "Resolution: inserted count={r} (None means unknown), {c} conflicts, {s} series in {t}s "\n',
     '        "Resolution: {r} rows resolved, {c} conflicts, {s} series in {t}s "\n'),
)


def operator_tail_before_reviewed_resolution_logs(source):
    tail = source.split('\nimport argparse\n', 1)[1]
    for reviewed, historical in _REVIEWED_OPERATOR_RESOLUTION_LOGS:
        assert source.count(reviewed) == 1 and tail.count(reviewed) == 1, 'REVIEWED_RESOLUTION_LOG_DELTA_CHANGED'
        tail = tail.replace(reviewed, historical, 1)
    return tail


class CurrentSecDefaultTests(unittest.TestCase):
    def test_unselected_default_source_tails_are_current_base_exact(self):
        # Operator tail: accepted PR911 head 7ec182b, blob 4b039ec9.
        # Parent 9135c68 tail d1b16920 differs only in the approved stale block.
        # Re-pinned 2026-11-04 (claude/hermes-selfheal-llm-20261104; prior pin
        # 381edbc4...): api_key_mode carried into the derived retry registry,
        # the stale block skips not-configured / deterministically failing
        # sources, and records deterministic retry failures. Needs reviewer
        # acceptance like the prior pins.
        # SCHED re-pinned 11bca7eb -> 01f537c3 (2026-11-04 wave): the only
        # scheduler edits are gdelt freq_h 0.083 -> 1, earnings_calendar
        # timeout_s 120 -> 300, and retirement hold_reasons on
        # baltic_exchange and dune. Needs reviewer acceptance like the prior pins.
        # SCHED re-pinned 01f537c3 -> 805ae5d9 (2026-11-05): the only scheduler
        # edit is the finra_short_volume registry entry's mod/cls, now the
        # aggregating subclass ingestion.altdata.finra_short_volume_agg.
        # FINRAShortVolumeAggPuller. The pinned producer is unchanged.
        # SCHED re-pinned 805ae5d9 -> 9c456151 (2026-11-05): supply_chain gains
        # "api_key_mode": "keyword" (the default 'first' passed the FRED key as
        # db_engine). Needs reviewer acceptance like the prior pins.
        # SCHED re-pinned 9c456151 -> cb33fac5 (2026-11-05): smart_money and
        # social_sentiment timeout_s 60 -> 240, because their Reddit RSS reads
        # can wait up to 150s for the shared request slot (reddit_rss.py).
        # OPER re-pinned 6a4aa404 -> 994cf156 (2026-11-05,
        # claude/helius-unconfigured-20261105): the only operator edits are the
        # new module-level _HELIUS_UNCONFIGURED_LOGGED flag and
        # _solana_deploy_sources() helper (inserted before the intelligence
        # task runner), and the 7c-ii Solana universe block now gets
        # (helius, deployer_registry) from that helper (both None when
        # HELIUS_API_KEY is unset) and closes helius only when it exists.
        # Needs reviewer acceptance like the prior pins.
        # SCHED re-pinned cb33fac5 -> ae8c0501 (2026-11-05): _classify_outcome
        # accepts the NO_DATA leaf status alongside UNCHANGED/NO_NEW_DATA (with
        # a 4-line comment), and _run_puller passes YFinancePuller output
        # through scheduler._normalize_expected_spy_refusal before classifying.
        # Needs reviewer acceptance like the prior pins.
        # OPER re-pinned 994cf156 -> b4d724c9 (2026-11-07,
        # claude/sleuth-intersections-20261107): the only operator edits are
        # the new _daily_intel_sleuth_dispatch function (inserted before
        # _daily_intel_holder_deal_overlap), its DailyIntelTask row after
        # holder_deal_overlap, and its DAILY_INTEL_HOLD_REASONS entry (held).
        # Needs reviewer acceptance like the prior pins.
        # OPER re-pinned b4d724c9 -> d7da3448 (2026-11-07,
        # claude/sleuth-dispatch-enable-20261107): sleuth_dispatch moves from
        # DAILY_INTEL_HOLD_REASONS to DAILY_INTEL_INITIAL_ALLOWLIST (owner
        # approval). Needs reviewer acceptance like the prior pins.
        # OPER re-pinned d7da3448 -> 59d5cee2 (2026-11-07,
        # claude/honest-lessons-20261107): postmortem_batch moves from
        # DAILY_INTEL_HOLD_REASONS to DAILY_INTEL_INITIAL_ALLOWLIST (owner
        # approval; postmortems no longer write lessons). Needs reviewer
        # acceptance like the prior pins.
        # SCHED re-pinned ae8c0501 -> a1595b64 (2026-11-07,
        # claude/darkpool-fetch-window-20261107): the only scheduler edit is
        # the dark_pool registry entry's timeout_s 60 -> 120 with a 3-line
        # comment (its bounded FINRA fetch window is 2-3 pages at ~6s each).
        # Needs reviewer acceptance like the prior pins.
        # SCHED re-pinned a1595b64 -> accdd222 (2026-11-07,
        # claude/log-missing-key-skips-20261107): the only scheduler edits are
        # MISSING_API_KEY_PREFIX (used by MissingPullerApiKey's message) and
        # _log_run writing a missing-key SKIPPED as SUCCESS / 0 rows /
        # "SKIPPED: Missing API key: X" (other skips stay unlogged). Needs
        # reviewer acceptance like the prior pins.
        # SCHED re-pinned accdd222 -> 5716c158 (2026-11-07,
        # claude/registry-divergence-aliases-20261107): the only scheduler
        # edit is _warn_registry_divergence also exempting the source_catalog
        # aliases _build_source_registry derives from REGISTRY_CATALOG_NAMES
        # (all 33 reported "orphans" were those aliases). Needs reviewer
        # acceptance like the prior pins.
        # SCHED re-pinned 5716c158 -> d0e133db (2026-11-08,
        # claude/hermes-gaps-20261108): the only scheduler edits are three
        # PULLER_REGISTRY entries: opportunity timeout_s 60 -> 120, edgar
        # timeout_s 180 -> 600 (with a 3-line comment), and sec_xbrl_shares
        # dropping kwargs limit=400 (with a 4-line comment). Needs reviewer
        # acceptance like the prior pins.
        # SCHED re-pinned d0e133db -> 0ae04652 (2026-11-08,
        # claude/retire-tiingo-fundamentals-20261108): the only scheduler
        # edit is a hold_reason on the tiingo_fundamentals registry entry
        # (owner retired it). Needs reviewer acceptance like the prior pins.
        # SCHED re-pinned 0ae04652 -> 8add8ca5 (2026-11-08,
        # claude/hermes-residuals-20261108): the only scheduler edit is the
        # unusual_whales registry entry, timeout_s 60 -> 240 with a trailing
        # comment (a 30-ticker scan takes ~126 s). Needs reviewer acceptance
        # like the prior pins.
        # SCHED re-pinned 8add8ca5 -> 3ca3c3f9 (2026-11-09,
        # claude/gdelt-rate-limit-20261109): the only scheduler edit is the
        # gdelt registry entry: timeout_s 60 -> 360 and its comments
        # (requests wait for the shared GDELT DOC gate; pull_recent stops
        # at deadline_at). Needs reviewer acceptance like the prior pins.
        # OPER re-pinned bd887fc7 -> 69b8efc2 (2026-11-13,
        # claude/edge-stream-20261113): the only operator edit is a 14-line
        # block at the top of run_intelligence_tasks (after the dry-run
        # return) that calls alpha_research.edge_stream.hermes.maybe_spawn_cycle
        # in a try/except; it only spawns a detached child and is inert
        # without the EDGE_STREAM_* env. Needs reviewer acceptance like the
        # prior pins.
        # SCHED re-pinned 3ca3c3f9 -> 01432bbd (2026-11-13,
        # claude/market-state-dix-gamma-20261113): the only scheduler edits are
        # a new finra_dix PULLER_REGISTRY entry (FINRADixPuller.pull_recent,
        # timeout_s 600, TIINGO_API_KEY, with a 2-line comment) and its
        # REGISTRY_CATALOG_NAMES alias finra_dix -> FINRA_SHORT_VOLUME. Needs
        # reviewer acceptance like the prior pins.
        # SCHED re-pinned 01432bbd -> 8bb8a00f (2026-11-17,
        # claude/scheduler-retire-dead-pullers-20261117): the only scheduler
        # edits are dated hold_reason values on the existing prediction_odds
        # and cloudflare_radar PULLER_REGISTRY entries (both never wrote a
        # row); no other field, entry or code changes. Needs reviewer
        # acceptance like the prior pins.
        # OPER re-pinned 69b8efc2 -> de4a1205 (2026-11-15, PR1219):
        # only Oracle startup sync failure logging changes DEBUG message text
        # to WARNING with safe class/SQLSTATE. SEC behavior is unchanged.
        # Requires reviewer acceptance like prior pins.
        # Then de4a1205 -> 58d56e41 (2026-11-15, merge of main into
        # feat/supply-chain-weekly-20261113, 3pacs/GRID#1179/#1182): PR1219's
        # edit plus #1182's two _run_intel_task calls appended to the Sunday
        # weekly block (supply_chain_parser.run_weekly,
        # supply_chain_edge_validator.run_weekly) with their comment.
        # Then 58d56e41 -> afc60c8e (2026-11-15, feat/supply-chain-8k-20261113,
        # 3pacs/GRID#1180/#1188): adds a _daily_intel_supply_chain_8k wrapper
        # (calls ingestion.altdata.supply_chain_8k.run_daily), its
        # DAILY_INTEL_TASKS entry after corporate_actions, and a
        # DAILY_INTEL_HOLD_REASONS entry: the task is held (not in
        # DAILY_INTEL_INITIAL_ALLOWLIST), so nothing new runs until the owner
        # releases it.
        # Then afc60c8e -> c119f620 (2026-11-16, feat/release-supply-chain-8k-20261116,
        # 3pacs/GRID#1180): the owner releases supply_chain_8k — its name moves
        # from DAILY_INTEL_HOLD_REASONS into DAILY_INTEL_INITIAL_ALLOWLIST with
        # a comment; no code path changes.
        # Then c119f620 -> c8cadc77 (2026-11-16, claude/gdelt-bulk-events-20261116):
        # adds a _daily_intel_gdelt_bulk_events wrapper (calls
        # ingestion.altdata.gdelt_bulk.run_daily), its budget constant
        # DAILY_INTEL_GDELT_BULK_BUDGET_S, its DAILY_INTEL_TASKS entry after
        # holder_deal_overlap, and a DAILY_INTEL_HOLD_REASONS entry: the task
        # is held, so nothing new runs until the owner releases it. Its hold
        # reason avoids naming the resolved table (schema-conformance guard).
        # Then c8cadc77 -> 3b406bba (2026-11-16, claude/gdelt-release-next-day-20261116):
        # the gdelt_bulk_events hold reason now says each day is dated D+1 or
        # later; text only, the task stays held.
        # Then 3b406bba -> 3b8fa7df (2026-11-16, claude/gdelt-gkg-loader-20261116):
        # adds _daily_intel_gdelt_gkg_daily (calls ingestion.altdata.gdelt_bulk.
        # run_gkg_daily), DAILY_INTEL_GDELT_GKG_BUDGET_S, its DAILY_INTEL_TASKS
        # entry after gdelt_bulk_events and a DAILY_INTEL_HOLD_REASONS entry:
        # held, nothing new runs until the owner releases it.
        # Then 3b8fa7df -> edfaf95e (2026-11-16, claude/gdelt-release-tasks-20261116):
        # the owner released gdelt_bulk_events and gdelt_gkg_daily ("1-4 for
        # gdelt"): both move from DAILY_INTEL_HOLD_REASONS into
        # DAILY_INTEL_INITIAL_ALLOWLIST with a comment each; no code changes.
        # Then edfaf95e -> 46709a4a (2026-11-17, claude/hermes-postmortem-last-20261117):
        # postmortem_batch moves from fifth to last in DAILY_INTEL_TASKS (it
        # always overruns its 180 s budget) and the ordering comment above the
        # tuple gains a paragraph; no wrapper, budget or allow-list change.
        # Then 46709a4a -> 413b8e70 (2026-11-17, claude/hermes-late-task-budgets-20261117):
        # corporate_actions and fundamental_divergence get their own budgets
        # (DAILY_INTEL_CORPORATE_ACTIONS_BUDGET_S 150, DAILY_INTEL_FUNDAMENTAL_
        # DIVERGENCE_BUDGET_S 60 -> 300; both ran past 60 s nightly and were
        # done_late) plus a comment block; the corporate_actions DAILY_INTEL_
        # TASKS entry names the new constant. No wrapper, cycle-budget,
        # allow-list or ordering change.
        # Then 413b8e70 -> 7a85e9a0 (2026-11-18, claude/hermes-intel-starvation-20261117):
        # the trust cycle leaves run_intelligence_tasks for its own step
        # (_run_trust_cycle_step, dispatched in run_cycle after
        # _run_sector_and_intelligence_steps; TRUST_CYCLE_* budgets, in-flight
        # guard, resumable progress). The daily-intel block moves up to run
        # right after active-hypothesis scoring. The TimesFM forecasts and
        # thesis snapshot keep their place on the forecasts' own 4h gate. No
        # SEC, FINRA or dispatch-prefix change. Needs reviewer acceptance like
        # the prior pins.
        # SCHED re-pinned 8bb8a00f -> 9aeee49b (2026-11-18, rebased onto #1249's
        # registry holds; branch alone was 01432bbd -> a907c59b) (2026-11-17,
        # claude/social-reddit-bluesky-20261117): the only scheduler edits are
        # a new social_ticker_series PULLER_REGISTRY entry
        # (SocialSentimentPuller.pull_ticker_series, freq_h 12, timeout_s 900,
        # with a 4-line comment) and its REGISTRY_CATALOG_NAMES alias
        # social_ticker_series -> SocialSentiment. No SEC, FINRA or dispatch
        # code changes. Needs reviewer acceptance like the prior pins.
        # SCHED re-pinned 9aeee49b -> 08c0356f (2026-11-18,
        # claude/social-free-reddit-apis-20261117): the only scheduler edits
        # are PULLER_REGISTRY data -- smart_money freq_h 0.167 -> 1 (Reddit now
        # read from the free Arctic Shift API, hourly) and the trailing
        # comments of smart_money / social_sentiment plus the 4-line comment
        # above social_ticker_series. No SEC, FINRA or dispatch code changes.
        # Needs reviewer acceptance like the prior pins.
        # SCHED re-pinned 08c0356f -> 44a4eadc (2026-11-23,
        # claude/gdelt-retire-20261123): the only scheduler edit is
        # PULLER_REGISTRY data -- a hold_reason on the gdelt entry (owner
        # retirement) with a 5-line comment above it. No SEC, FINRA or
        # dispatch code changes. PR #1407 re-pins the same base for its
        # quiverquant timeout_s edit; whichever merges second re-pins on the
        # merged tail. Needs reviewer acceptance like the prior pins.
        # SCHED re-pinned 44a4eadc -> da7202ec (2026-11-24,
        # claude/puller-triage-20261123-a5d8fb, on main 6def2bcc with the
        # GDELT hold above already merged): the only further scheduler edit is
        # PULLER_REGISTRY data -- quiverquant timeout_s 120 -> 240 (runs take
        # 84-124 s) with a trailing comment. etf_flows stays at 120. No SEC,
        # FINRA or dispatch code changes. Needs reviewer acceptance like the
        # prior pins.
        # SCHED re-pinned da7202ec -> bb3f67d0 (2026-11-26,
        # claude/etf-flows-timeout-600-20261126, on main 7686d834): the only
        # scheduler edit is PULLER_REGISTRY data on the etf_flows entry --
        # timeout_s 120 -> 600 (full 13F read 346 s; the #1409 re-run dedupe
        # it waited for is live) with a trailing comment, and a new
        # repair_hold_reason key that hermes_fixers reads so Hermes never
        # repairs it. No SEC, FINRA or dispatch code changes. Needs reviewer
        # acceptance like the prior pins.
        # OPER re-pinned 7a85e9a0 -> 754dfee2 (2026-11-22,
        # claude/hermes-weekly-due-20261122): the Sunday weekly block leaves
        # run_intelligence_tasks for its own step (_run_weekly_intel_step,
        # dispatched in run_cycle after _run_trust_cycle_step): a due-period
        # rule from Sunday 03:00 UTC (24 h minimum gap after a completed run)
        # instead of the 03:00-03:10 start window,
        # WEEKLY_INTEL_TASKS with per-task budgets, a per-cycle budget, a
        # persisted per-task ledger, and last_weekly_intel set only when every
        # task has a final outcome. Each weekly call is unchanged. No SEC,
        # FINRA or dispatch-prefix change. Needs reviewer acceptance like the
        # prior pins.
        # OPER re-pinned 754dfee2 -> d7cd2a46 (2026-11-27,
        # claude/m1-postmortem-budget-20261127; revised after Codex review
        # 6085439290): the only operator edits are the daily-intel postmortem
        # budget (DAILY_INTEL_POSTMORTEM_TASK_BUDGET_S 180 -> 300, with its
        # comment), the new DAILY_INTEL_POSTMORTEM_DEADLINE_MARGIN_S and
        # DAILY_INTEL_POSTMORTEM_FINISH_GUARD_S, a comment stating that cycle
        # admission is soft by design, and _daily_intel_postmortem_batch, which
        # now passes deadline (no new rows after budget - margin) and finish_by
        # (the whole call returns before the wrapper's limit) to batch_postmortem
        # so the batch ends inside its budget instead of timing out, being
        # blacklisted and finishing late. No SEC, FINRA or dispatch change.
        # Needs reviewer acceptance like the prior pins.
        # OPER re-pinned again d7cd2a46 -> d833a7fa (2026-11-27, same branch; revised after Codex
        # review 6086916890): the postmortem task's wrapper budget is capped
        # to what is left of the OUTER intelligence step (new
        # DAILY_INTEL_OUTER_STEP_RESERVE_S and DAILY_INTEL_POSTMORTEM_MIN_ALLOWANCE_S,
        # DailyIntelTask.bounded_by_outer set only on postmortem_batch,
        # _run_daily_intel_block(step_deadline=...) granting min(budget, outer
        # remainder - reserve) or deferring the task without counting an attempt,
        # _DAILY_INTEL_TASK_ALLOWANCE_S read by _daily_intel_postmortem_batch,
        # and run_intelligence_tasks computing step_deadline at its start). No
        # other task's budget, no SEC, FINRA or dispatch change. Needs reviewer
        # acceptance like the prior pins.
        # OPER re-pinned d833a7fa -> 42ba0a88 (2026-11-27,
        # claude/oracle-loud-all-abstained-20261127, on main after #1500): the
        # Oracle forward pass reports "all_abstained" (some captured ticker
        # abstained) or "no_result" (none had a candidate) instead of
        # "completed" when no captured ticker holds a forecast, and adds four
        # result keys (tickers_with_forecast, tickers_abstained,
        # tickers_without_candidates, abstention_reasons); the new stateless
        # _oracle_forward_alert helper asks oracle.forward_alert whether the
        # session's alert is due and sends the generic e-mail once (how the
        # pass ended goes to the log, not the mail); _run_oracle_forward_step
        # calls it in its finally block and records the timeout cooldown for
        # the two new statuses exactly as it did when those passes were called
        # "completed". No SEC, FINRA or dispatch-prefix change. Needs reviewer
        # acceptance like the prior pins.
        # OPER re-pinned 42ba0a88 -> c40aaf76 (2026-11-27,
        # claude/oracle-forward-retry-20261127): the forward pass's durable
        # gate takes its interval from _oracle_forward_retry_plan (new; reads
        # oracle.forward_health, falls back to hourly on any error) instead
        # of a fixed 3600 s and returns retry_after_s when it defers; each
        # pass writes how it ended through _record_oracle_forward_outcome
        # (new; one insert-only oracle_iterations row carrying the pass
        # status, the attempt row's own clock from INSERT ... RETURNING, and
        # each cohort ticker's outcome); _run_oracle_forward_step
        # keeps state.oracle_forward_gap_s through the new
        # _oracle_forward_next_gap helper (600 s after an all-abstained or
        # capture-less pass, else hourly). No SEC, FINRA or dispatch-prefix
        # change. Needs reviewer acceptance like the prior pins.
        # OPER re-pinned c40aaf76 -> eca7cbd1 (2026-12-01,
        # claude/oracle-no-vote-reasons-20261201): reporting only. The forward
        # pass carries pass_outcome's new no_vote_reasons (how the models left
        # each ticker without a forecast) into its no_result log line, its
        # result dict, and _record_oracle_forward_outcome, which gains a
        # keyword-only no_vote_reasons argument passed to outcome_note. No
        # status, gate, interval, SEC, FINRA or dispatch-prefix change.
        # Needs reviewer acceptance like the prior pins.
        # PR1102 (9fe8b16b) replaces the ordinary Oracle slot with a bounded
        # forward pass and adds its helpers and budget. The SEC dispatch
        # prefix and entire smart_scheduler.py match parent 18e49822.
        # SCHED re-pinned bb3f67d0 -> 70fb4aa6 (2026-12-03,
        # claude/puller-run-pr1-31151e, on main 1cfce51b): "run one puller
        # once" PR 1, a move with identical behaviour. The outcome classifier
        # (_ROW_COUNT_KEYS through _classify_outcome, OUTCOME_* constants),
        # MISSING_API_KEY_PREFIX and MissingPullerApiKey move unchanged to
        # ingestion/puller_run.py and stay here as import aliases under the
        # old names; _run_puller builds its kwargs with
        # puller_run.prepare_call and judges with puller_run.conclude (same
        # resolution, stop wiring, SPY normalization and freshness rule);
        # _build_puller_instance calls puller_run.build_puller with an
        # environ lookup; _update_last_pull writes through
        # puller_run.PostgresFreshness (LOWER(name) = LOWER(:name), same row
        # for every ASCII catalog name); fred, fed_liquidity and uk_companies
        # write their existing api_key_mode "first" explicitly. No SEC, FINRA,
        # options-adapter or tick change. Needs reviewer acceptance like the
        # prior pins.
        # SCHED re-pinned 70fb4aa6 -> 75a0401a and OPER eca7cbd1 -> 2b3de739
        # (2026-12-03, claude/puller-run-pr2, on main 59d1ff75 after #1557): "run one
        # puller once" PR 2, behaviour. SmartScheduler: _run_puller calls
        # _build_puller_instance(puller, cls) without os.environ, so keys
        # come from settings then the environment (an explicit environ
        # mapping is still honoured), drops its now-unused local os import,
        # records the writer's SOURCE_NAME before dispatch and passes the
        # writer and that identity to puller_run.conclude (a writer that
        # declares another row after the call is FAILED, never fresh), and
        # its constructor calls puller_run.preload_settings() so config is
        # first imported at start-up, never inside a Pull run. Operator:
        # the stale-refresh _retry_source call passes
        # deadline_at=cycle_deadline; nothing else. No SEC, FINRA, options-
        # adapter or tick change. Needs reviewer acceptance like the prior
        # pins.
        # OPER re-pinned 2b3de739 -> 8671125f (2026-12-04,
        # claude/repair-ledger-pr1-20261204): slice B PR 1, one per-source
        # repair ledger (scripts/hermes_repair_ledger.py). The fixers import
        # list drops fill_data_gaps (deleted, no non-test caller),
        # _record_deterministic_failure, repair_deterministically_blocked and
        # note_repair_failure/note_repair_recovered, and gains
        # _sync_repair_store, settle_repair and the hermes_repair_ledger
        # module; _STALE_NO_HANDLER is gone; _stale_refresh_not_actionable
        # asks the ledger's admit() (held incl. repair_hold_reason, too slow,
        # skip, cooldown, in flight) instead of the deterministic skip and the
        # no-handler set, and logs once per source and reason; step 2b moves
        # unchanged in bounds (15 admitted retries, cycle_deadline, attempt=1,
        # deadline_at) into the new _refresh_stale_sources(), which syncs the
        # ledger once and records every outcome through settle_repair instead
        # of state.cooldowns / note_repair_* / _record_deterministic_failure.
        # No SEC, FINRA, dispatch-prefix, schedule or step-order change. Needs
        # reviewer acceptance like the prior pins.
        # SCHED re-pinned 75a0401a -> c5c72b6c (2026-12-06,
        # claude/cut-quiver-twelve-b9d1a4): PULLER_REGISTRY data only. The
        # quiverquant and congressional entries gain a dated hold_reason (owner
        # decision 2026-12-06: QuiverQuant cancelled; see
        # ingestion/retired_feeds.py); the quiverquant entry's trailing comment
        # moves inside the dict with no text change. No SEC, FINRA, options-
        # adapter, tick or dispatch change. Needs reviewer acceptance like the
        # prior pins.
        # SCHED re-pinned c5c72b6c -> ee965eb8 (2026-12-15,
        # claude/tiingo-prices-after-d-20261215, GRID #1129): the tiingo
        # backstop is held 18:00-20:15 New York. New TIINGO_BACKSTOP_HOLD_ET and
        # tiingo_backstop_held() before _cftc_cot_is_due, one early "not due"
        # return for name == "tiingo" in SmartScheduler._is_due, and one comment
        # line on the tiingo PULLER_REGISTRY entry. No SEC, FINRA, options-
        # adapter, tick or dispatch change; no other puller's due rule changes.
        # Needs reviewer acceptance like the prior pins.
        # OPER re-pinned 8671125f -> c5a082a4 (GRID #1536): metadata-only
        # Oracle forward receipt and its two existing result-count projections.
        # No SEC/FINRA prefix, scheduler, cadence, or alert behavior changes.
        # OPER re-pinned c5a082a4 -> 1ac895cc (2026-12-21,
        # claude/todo-job-fixes-20261221): a timeout writes the 24 h cooldown
        # entry only for the steps that read it (new TIMEOUT_GATED_STEPS:
        # oracle_cycle, signal_classification, anomaly_narration,
        # knowledge_mapping), in _run_with_timeout and in the cycle watchdog;
        # docstrings that described the old entry follow. The unused
        # maybe_run_pipeline import and PIPELINE_INTERVAL_HOURS are gone. No
        # step's schedule, order, timeout or gate changes, and no SEC, FINRA
        # or dispatch-prefix change. Needs reviewer acceptance like the prior
        # pins.
        # OPER re-pinned 1ac895cc -> 400f7dfe (2026-12-29,
        # claude/trust-sync-short-writes-20261229): the only operator edit is
        # two lines in _trust_cycle_summary that carry
        # actor_trust_sync_incomplete, why the actor trust sync stopped early,
        # when there is a reason. No step's schedule, order, timeout or gate
        # changes, and no SEC, FINRA or dispatch-prefix change. Needs reviewer
        # acceptance like the prior pins.
        # SCHED re-pinned ee965eb8 -> 84a64897 (2026-12-29,
        # claude/sffed-news-sentiment-20261229): one new PULLER_REGISTRY entry,
        # sf_fed_news_sentiment (daily, 300 s), and its comment line. No other
        # scheduler change. Needs reviewer acceptance like the prior pins.
        # SCHED re-pinned 84a64897 -> ac92fa4a and OPER 400f7dfe -> 86a13c66
        # (2026-12-29, claude/hyperliquid-funding-20261229): one new
        # PULLER_REGISTRY entry, hyperliquid (every 4 h, 180 s), and its comment
        # line; the operator drops the matching skip_runtime stub from
        # _SOURCE_EXTRAS, since the class now fits the runner. No other change.
        # Needs reviewer acceptance like the prior pins.
        # OPER re-pinned 86a13c66 -> aefa8b07 (2026-12-30, GRID #1990,
        # claude/sector-bound-financial-lists-20261229): one new step,
        # _run_financial_list_refresh_step (180 s limit, 30 min wait after a
        # failure), its two constants and state dict, its call between the
        # sector health and intelligence tasks, and `date` in the datetime
        # import. No other step's schedule, order, timeout or gate changes, and
        # no SEC, FINRA or dispatch-prefix change. Needs reviewer acceptance
        # like the prior pins.
        # SCHED re-pinned ac92fa4a -> 302f214d (2026-12-30,
        # claude/vix-stored-before-open-20261230): PULLER_REGISTRY data only,
        # cboe freq_h 24 -> 6 and its comment, so the VIX close is stored
        # before the next open. No SEC, FINRA, options-adapter, tick or
        # dispatch change. Needs reviewer acceptance like the prior pins.
        # SCHED re-pinned 302f214d -> 3bbce5a4 (2026-12-31,
        # claude/yfinance-futures-window-20261231): new _retry_minutes() after
        # _cooldown_minutes, used by _record_result and by the restart rebuild
        # in place of the two inline options expressions. A PARTIAL yfinance
        # run waits at most its own freq_h; options PARTIAL stays 30 min and
        # every FAILED or TIMEOUT keeps the full backoff. No SEC, FINRA,
        # options-adapter, tick, registry or dispatch change. Needs reviewer
        # acceptance like the prior pins.
        # OPER re-pinned aefa8b07 -> bfc3691a (2027-01-02,
        # claude/oracle-breadth-20270102): ORACLE_BREADTH_TIMEOUT_SECONDS, the
        # new _run_oracle_breadth_step() and its one call (7d-i) after the
        # SPY/QQQ step. No other step's schedule, order, timeout or gate
        # changes, and no SEC, FINRA or dispatch-prefix change. Needs reviewer
        # acceptance like the prior pins.
        for path,marker,pin in [(OPER,'\nimport argparse\n','bfc3691a085d803a06954286d464e584df7a5803f79427ea21304491c7a76c09'),(SCHED,'\nimport calendar\n','3bbce5a46a218baa62cf1e5cd3b01f8255721c92e83bc09bf297fa90a99957b2')]:
            source = path.read_text(encoding='utf-8')
            tail = scheduler_tail_before_reviewed_options_delta(source) if path == SCHED else operator_tail_before_reviewed_resolution_logs(source)
            self.assertEqual(digest(tail.encode()), pin)

    def test_default_tail_pin_rejects_guard_and_unselected_source_mutations(self):
        original=OPER.read_text()
        mutations=[
            ('stale_attempted >= 15','stale_attempted >= 16'),
            (' or time.monotonic() >= cycle_deadline',''),
            ('if _stale_refresh_not_actionable(stale):','if False:'),
            ('if isinstance(verdict, hermes_repair_ledger.Refuse):','if False:'),
            ('Oracle forward receipt {receipt}', 'mutated receipt {receipt}'),
            ('def git_pull() -> dict[str, Any]:','def unintended_git_pull() -> dict[str, Any]:'),
            ('_run_oracle_forward_step(engine, state, dry_run, cycle_result, cycle_deadline)',
             '_run_oracle_forward_step(engine, state, False, cycle_result, cycle_deadline)'),
        ]
        read=Path.read_text
        for before,after in mutations:
            with self.subTest(mutation=before):
                self.assertIn(before,original)
                changed=original.replace(before,after,1)
                def changed_read(path,*args,**kwargs):
                    return changed if path==OPER else read(path,*args,**kwargs)
                with patch.object(Path,'read_text',changed_read):
                    with self.assertRaises(AssertionError):
                        self.test_unselected_default_source_tails_are_current_base_exact()

    def test_reviewed_options_delta_and_unrelated_scheduler_mutations_are_rejected(self):
        original = SCHED.read_text(encoding='utf-8')
        mutations = [
            ('if guarded is not None:', 'if False:'),
            ('self._puller = None', 'self._puller = OptionsPuller(db_engine=db_engine)'),
            ('capture_source="smart_scheduler"', 'capture_source="options_puller"'),
            ('schwab_only["deadline_at"] = deadline_at', 'schwab_only["deadline_at"] = None'),
            ('== "schwab"):', '!= "cboe"):'),
            ('SKIP_RETRY_MINUTES = 30', 'SKIP_RETRY_MINUTES = 31'),
        ]
        read = Path.read_text
        for before, after in mutations:
            with self.subTest(mutation=before):
                self.assertIn(before, original)
                changed = original.replace(before, after, 1)
                def changed_read(path, *args, **kwargs):
                    return changed if path == SCHED else read(path, *args, **kwargs)
                with patch.object(Path, 'read_text', changed_read):
                    with self.assertRaises(AssertionError):
                        self.test_unselected_default_source_tails_are_current_base_exact()

    def test_all_accepted_sec_function_bodies_are_preserved(self):
        manifest=accepted_sec_source_manifest(SCHED.read_text())
        self.assertEqual([row[0] for row in manifest['nodes']],list(_ACCEPTED_SEC_NAMES))
        self.assertEqual(accepted_sec_source_digest(SCHED.read_text()),_ACCEPTED_SEC_SOURCE_SHA256)

    def test_reviewed_backlog_allowance_rejects_mutation_or_duplication(self):
        original = SCHED.read_text(encoding='utf-8')
        reviewed = '        summary["still_due"] = [p["name"] for p in due[summary["ran"]:]]\n'
        self.assertEqual(original.count(reviewed), 1)
        mutations = [
            original.replace(reviewed, reviewed.replace('summary["ran"]', 'summary["ran"] + 1'), 1),
            original.replace(reviewed, reviewed.replace('summary["ran"]', 'MAX_PULLERS_PER_TICK'), 1),
            original + '\n' + reviewed,
            original.replace('MAX_PULLERS_PER_TICK = 8', 'MAX_PULLERS_PER_TICK = 9', 1),
        ]
        read = Path.read_text
        for changed in mutations:
            with self.subTest(changed=changed != original):
                self.assertNotEqual(changed, original)
                def changed_read(path, *args, **kwargs):
                    return changed if path == SCHED else read(path, *args, **kwargs)
                with patch.object(Path, 'read_text', changed_read):
                    with self.assertRaises(AssertionError):
                        self.test_unselected_default_source_tails_are_current_base_exact()

    def test_reviewed_operator_log_allowance_rejects_mutation_or_duplication(self):
        original = OPER.read_text(encoding='utf-8')
        read = Path.read_text
        for reviewed, historical in _REVIEWED_OPERATOR_RESOLUTION_LOGS:
            self.assertEqual(original.count(reviewed), 1)
            mutations = [
                original.replace(reviewed, reviewed.replace('None means unknown', 'None means zero'), 1),
                original.replace(reviewed, historical, 1),
                original + '\n' + reviewed,
                original.replace('\nimport argparse\n', '\n' + reviewed + '\nimport argparse\n', 1),
            ]
            for changed in mutations:
                with self.subTest(reviewed=reviewed, changed=changed != original):
                    self.assertNotEqual(changed, original)
                    def changed_read(path, *args, **kwargs):
                        return changed if path == OPER else read(path, *args, **kwargs)
                    with patch.object(Path, 'read_text', changed_read):
                        with self.assertRaises(AssertionError):
                            self.test_unselected_default_source_tails_are_current_base_exact()

    def test_reviewed_operator_allowance_preserves_sec_body_guard(self):
        original = SCHED.read_text(encoding='utf-8')
        before = 'class SecOnlyRefused(ValueError):'
        self.assertEqual(original.count(before), 1)
        changed = original.replace(before, 'class SecOnlyRefused(RuntimeError):', 1)
        read = Path.read_text
        def changed_read(path, *args, **kwargs):
            return changed if path == SCHED else read(path, *args, **kwargs)
        with patch.object(Path, 'read_text', changed_read):
            with self.assertRaises(AssertionError):
                self.test_all_accepted_sec_function_bodies_are_preserved()

    def test_sec_wrong_source_and_clock_refuse_before_reads(self):
        m=front();selection={'schema':'hermes-sec-only-v1','base':m._SEC_ONLY_BASE,
          'source':'other','module':'ingestion.altdata.sec_xbrl_shares','class':'SECXBRLSharesPuller',
          'method':'pull_all','kwargs':{'tickers':['AAPL'],'limit':1,'backfill_days':0},
          'artifacts':{},'root_binding':{},'driver_admission':{}}
        raw=encode(selection);reads=[]
        result=m.run_sec_only_job(raw,digest(raw),read_bytes=lambda *a:reads.append(a))
        self.assertEqual(result['code'],'SOURCE_ALLOWLIST');self.assertEqual(reads,[])
        for raw in (b'{"x":1,"x":2}',b'{"x":NaN}'):
            with self.assertRaises(m.SecOnlyRefused):m._sec_json(raw)
        with self.assertRaises(m.SecOnlyRefused):m._sec_outer_clock(True,lambda:1.)
    def test_sec_early_operator_still_refuses_without_broad_imports(self):
        from tempfile import TemporaryDirectory

        original=builtins.__import__;effects=[]
        def imp(name,*a,**k):
            if name.split('.')[0] in ('loguru','sqlalchemy','config','ingestion','orchestration','oracle'):
                effects.append(name);raise RuntimeError('broad import forbidden')
            return original(name,*a,**k)
        with TemporaryDirectory() as directory:
            selection = Path(directory) / 'selection.json'
            raw = b'{}'
            selection.write_bytes(raw)
            for args,code in [
                (['--sec-unknown'], 'CLI_OR_INPUT_REFUSED'),
                (['--sec-only','--sec-selection',str(selection),'--sec-selection-sha256',digest(raw)],
                 'SELECTION_FIELDS'),
            ]:
                with self.subTest(args=args), patch.object(sys,'argv',[str(OPER),*args]), \
                     patch('os.chdir',side_effect=lambda *a:effects.append('chdir')), \
                     patch.object(builtins,'__import__',imp), contextlib.redirect_stdout(io.StringIO()) as out:
                    with self.assertRaises(SystemExit) as caught:
                        runpy.run_path(str(OPER),run_name='__main__')
                self.assertEqual(caught.exception.code,2)
                receipt=json.loads(out.getvalue())
                self.assertEqual((receipt['status'],receipt['code']),('REFUSED',code))
                self.assertEqual(effects,[])


class SecPreservationEncodingTests(unittest.TestCase):
    def test_exact_body_text_and_terminal_newline_are_preserved(self):
        source="def _sec_fixture(value=1):\n    # exact comment\n    return value + 2\n"
        self.assertEqual(accepted_sec_source_manifest(source),{
            'schema':'hermes-sec-exact-source-v1','nodes':[['_sec_fixture',source]]})

    def test_complete_multiline_and_stacked_decorators_are_preserved(self):
        source="@(\n    wrap('first')\n)\n@other(2)\ndef _sec_fixture():\n    return 1\n"
        self.assertEqual(accepted_sec_source_manifest(source)['nodes'],[['_sec_fixture',source]])

    def test_body_signature_comment_and_decorator_mutations_change_digest(self):
        source="@wrap('original')\ndef _sec_fixture(value=1):\n    # original comment\n    return value + 2\n"
        original=accepted_sec_source_digest(source)
        for before,after in [("'original'","'changed'"),('value=1','value=3'),
                             ('original comment','changed comment'),('value + 2','value + 4')]:
            with self.subTest(before=before):
                self.assertNotEqual(accepted_sec_source_digest(source.replace(before,after)),original)

    def test_name_order_removal_and_addition_change_digest(self):
        first="def _sec_first():\n    return 1\n"
        second="def _sec_second():\n    return 2\n"
        original=accepted_sec_source_digest(first+second)
        for changed in [second+first,first,first+second+"class SecOnlyRefused(Exception):\n    pass\n",
                        (first+second).replace('_sec_first','_sec_renamed')]:
            with self.subTest(source=changed):
                self.assertNotEqual(accepted_sec_source_digest(changed),original)

    def test_unselected_source_and_position_do_not_change_protected_frame(self):
        source="def _sec_fixture():\n    return 1\n"
        shifted="# outside protected source\n\n"+source+"\ndef ordinary():\n    return 8\n"
        self.assertEqual(accepted_sec_source_manifest(shifted),accepted_sec_source_manifest(source))

    def test_no_ast_dump_representation_dependency(self):
        source="class SecOnlyRefused(ValueError):\n    pass\n"
        with patch.object(ast,'dump',side_effect=AssertionError('version-dependent AST dump forbidden')):
            self.assertEqual(accepted_sec_source_manifest(source)['nodes'],[['SecOnlyRefused',source]])


class GuardianWorkflowRuntime(WorkflowRuntime):
    """Synthetic process boundary; actual V8 supervisor and receipt guards run.

    No GuardianHandle constructor/native method or guardian_main is invoked.
    Parent-death/control watching is an inert arm here, not kernel proof.
    """
    def __init__(self,driver, *, guardian_fault=None):
        super().__init__(driver)
        self.guardian_fault=guardian_fault
        self.guardian_events=[];self.guardian_frames=[];self.guardian_handles=[]

    def launch(self,context,bound):
        packet=json.loads(bound)
        def spawn(owner,packet_bytes, *, arm):
            self.guardian_events.append('spawn')
            return super(GuardianWorkflowRuntime,self).launch(owner,packet_bytes)
        guard_runtime=types.SimpleNamespace(clock=self.clock,wait=self.wait,
            _spawn_worker=spawn,
            close=lambda owner:self.guardian_events.append('guardian_context_closed'))
        arm=types.SimpleNamespace(armed=True,end=packet['call']['t0']+150,
                                 clock=self.clock,check=lambda:'NONE')
        frame=self.driver.supervise_guarded_worker(guard_runtime,context,bound,arm)
        if self.guardian_fault=='packet':
            frame['attempt_packet_sha256']='0'*64
        if self.guardian_fault=='worker_eof':
            frame['stop']['stderr_eof']=False
        self.guardian_frames.append(frame)
        # Only the OS-owned handle boundary is projected. Exact class identity
        # makes real run_live validate the guardian frame and nested worker.
        handle=object.__new__(self.driver.GuardianHandle)
        handle.owner=context;handle.identity=(handle,1)
        handle.output=bytearray(encode(frame));handle.closed=False
        handle.poll=lambda:0
        handle.reap=lambda code:code==0
        handle.capture_complete=lambda:True
        handle.signal=lambda kind:False
        def close():
            handle.closed=True
            return self.guardian_fault!='close'
        handle.close=close
        self.guardian_handles.append(handle)
        if self.guardian_fault=='late':
            self.c.now=460.0
        return handle


class FinraV8CallerCouplingTests(unittest.TestCase):
    # These six cases are prepared source, UNRUN until a finite allocation.
    def harness(self,guardian_fault=None):
        h=FinraCompositionHarness()
        h.runtime=GuardianWorkflowRuntime(h.driver,guardian_fault=guardian_fault)
        # Keep the original runtime/clock; use the actual caller-loaded classes.
        # The real loader still validates and executes the exact pinned bytes.
        load=h.ns['_sec_load']
        def bind_runtime(path,raw,expected_sha):
            module=load(path,raw,expected_sha)
            h.runtime.driver=module
            return module
        h.ns['_sec_load']=bind_runtime
        return h

    def test_exact_v8_dependency_pin_and_unchanged_profile(self):
        h=self.harness()
        self.assertEqual(h.m._FINRA_SELECTED_PINS['driver'],
            '4bb5204c2fd45b1714688dda1d892b1192ef7be1217e4d3abc350b42fc27ee68')
        self.assertEqual(digest(h.files[h.driver_path]),h.m._FINRA_SELECTED_PINS['driver'])
        self.assertEqual(h.m._FINRA_SELECTED_PINS['producer'],
            '76579df966612c7f215a9f9c27251574ec13488a31c1e40221dbe09a651337f5')
        self.assertEqual(h.selection['kwargs'],{'trade_date':'2026-10-13',
            'url':'https://cdn.finra.org/equity/regsho/daily/CNMSshvol20261013.txt',
            'market_prefix':'CNMS','dry_run':False})
        self.assertEqual(h.runtime.launches,0);self.assertFalse(h.runtime.spent)

    def test_actual_v8_guardian_supervisor_receipt_composes_through_caller(self):
        h=self.harness();r=h.run()
        self.assertEqual(r['status'],'COMPLETE');self.assertEqual(r['driver_invocations'],1)
        self.assertEqual(h.constructors,1);self.assertEqual(h.runtime.launches,1)
        self.assertEqual(h.runtime.guardian_events,['spawn','guardian_context_closed'])
        self.assertEqual(h.runtime.guardian_frames[0]['schema'],'finra-independent-guardian-v1')
        self.assertTrue(h.runtime.guardian_frames[0]['stop']['reaped'])
        self.assertTrue(h.runtime.guardian_frames[0]['stop']['stdout_eof'])
        self.assertTrue(h.runtime.guardian_frames[0]['stop']['stderr_eof'])
        self.assertTrue(h.runtime.guardian_handles[0].closed)
        self.assertEqual(r['workflow']['frame']['origin'],10.)
        self.assertEqual(r['workflow']['frame']['end'],460.)
        self.assertEqual(r['workflow']['observed_transaction_ack'],'ACKNOWLEDGED')
        self.assertEqual(r['workflow']['observed_committed_rows'],2)
        self.assertFalse(r['native_accepted']);self.assertFalse(r['live_qualified'])
        self.assertFalse(r['workload_success']);self.assertEqual(r['commit'],'UNKNOWN')

    def test_old_driver_selection_pin_refuses_before_reads_or_constructor(self):
        h=self.harness()
        h.selection['artifacts']['driver']['sha256']='717041aa520f3c179f41c8dc9af1d31641b754f7f20b9f56ecdc4bfe23c54b31'
        r=h.run()
        self.assertEqual((r['status'],r['code']),('REFUSED','SOURCE_PIN'))
        self.assertEqual(h.reads,[]);self.assertEqual(h.constructors,0)
        self.assertEqual(h.runtime.launches,0);self.assertFalse(h.runtime.spent)

    def test_old_driver_admission_pin_refuses_before_constructor(self):
        h=self.harness()
        h.packet['runtime']['driver_sha256']='717041aa520f3c179f41c8dc9af1d31641b754f7f20b9f56ecdc4bfe23c54b31'
        r=h.run()
        self.assertEqual((r['status'],r['code']),('REFUSED','ADMISSION_BINDING'))
        self.assertEqual(h.constructors,0);self.assertEqual(h.runtime.events,[])
        self.assertEqual(h.runtime.launches,0);self.assertFalse(h.runtime.spent)

    def test_invalid_guardian_identity_or_worker_closure_never_retries(self):
        for fault in ('packet','worker_eof','close'):
            with self.subTest(fault=fault):
                h=self.harness(fault);r=h.run()
                self.assertEqual(r['status'],'UNKNOWN')
                self.assertEqual(r['driver_invocations'],1);self.assertEqual(h.runtime.launches,1)
                self.assertEqual(h.constructors,1);self.assertTrue(h.runtime.spent)
                self.assertEqual(r['commit'],'UNKNOWN');self.assertFalse(r['workload_success'])
                self.assertFalse(r['native_accepted']);self.assertFalse(r['live_qualified'])

    def test_guardian_late_original_deadline_stays_unknown(self):
        h=self.harness('late');r=h.run()
        self.assertEqual(r['status'],'UNKNOWN');self.assertEqual(r['driver_invocations'],1)
        self.assertEqual(h.runtime.launches,1);self.assertEqual(h.constructors,1)
        self.assertTrue(h.runtime.spent);self.assertTrue(h.runtime.guardian_handles[0].closed)
        self.assertEqual(r['commit'],'UNKNOWN');self.assertFalse(r['native_accepted'])

