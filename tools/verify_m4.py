#!/usr/bin/env python3
"""Real M4 GUI/background query/CSV integration; visible observation is separate."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import socket
import sqlite3
import sys
import time
from verify_m0 import ROOT, Checks, save_json, verify_archives
from verify_m1 import Scenario, require
from check_m4 import check


class GuiScenario(Scenario):
    def __init__(self, build, directory, state):
        super().__init__(build, directory)
        self.state = state
        self.config = json.loads((ROOT / 'config/gateway.m4.json').read_text())
        self.config['storage']['path'] = str(state / 'gateway.db')
        self.run_id = self.config['gateway_id'] = 'm4-verification'
        self.config_path = directory / 'config.json'
        save_json(self.config_path, self.config)

    def observe_alarms(self):
        try:
            with sqlite3.connect(f'file:{self.state / "gateway.db"}?mode=ro',uri=True,timeout=.02) as db:
                rows=[json.loads(raw) for (raw,) in db.execute('SELECT payload FROM alarm_events WHERE active=1')]
            with (self.directory/'committed-alarms.jsonl').open('a') as f:
                f.write(json.dumps({'observed_utc_ms':time.time()*1000,'rows':rows})+'\n')
        except sqlite3.OperationalError as error:
            # Startup table absence and bounded BUSY are not successful observations.
            if not any(text in str(error) for text in ('no such table','unable to open','locked')):raise

    def sleep(self, seconds):
        end=time.monotonic()+seconds
        while time.monotonic()<end:
            if self.gateway is not None:require(self.gateway.poll() is None,'GUI提前退出')
            require(not self.reader_errors,'订阅端读取失败')
            self.observe_alarms();time.sleep(min(.05,max(0,end-time.monotonic())))

    def frozen_pending(self, deadline=None):
        end=min(time.monotonic()+2,deadline if deadline is not None else float('inf'))
        attempts=0
        while True:
            try:
                with sqlite3.connect(f'file:{self.state / "gateway.db"}?mode=ro',uri=True,
                                     timeout=max(.001,min(.03,end-time.monotonic()))) as db:
                    return db.execute('SELECT id,message_id FROM ledger WHERE acked=0 ORDER BY id').fetchall()
            except sqlite3.OperationalError as error:
                code=getattr(error,'sqlite_errorcode',0)&255
                if code not in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED):raise
                attempts+=1
                with (self.directory/'read-retries.jsonl').open('a') as output:
                    output.write(json.dumps({'monotonic':time.monotonic(),'attempt':attempts,'error':str(error),'deadline':end})+'\n')
                require(time.monotonic()<end,'待发集合只读核对在固定截止内一直被锁定')
                time.sleep(min(.01,max(0,end-time.monotonic())))

    def start_gui(self, name, seconds=300):
        self.stop_file = self.directory / (name + '.stop')
        folder = self.directory / name
        folder.mkdir()
        self.gateway = self.launch(name, ['env', 'QT_QPA_PLATFORM=offscreen', self.build / 'test_gui',
            self.config_path, folder, str(seconds), self.stop_file])
        self.gateway_log = self.directory / (name + '.log')
        return folder

    def stop_gui(self, name):
        started = time.monotonic()
        self.stop_file.write_text('stop\n')
        process, self.gateway = self.gateway, None
        code = process.wait(timeout=5)
        require(code == 0, f'{name} GUI退出失败：{code}')
        self.results[name] = {'exit_code': code, 'stop_seconds': time.monotonic()-started}

    def execute(self):
        for port in (15020, 15021, 18883, 18884, 18885):
            with socket.socket() as probe:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                probe.bind(('127.0.0.1', port))
        self.simulator(0); self.simulator(1); self.start_broker(); self.subscribe()
        self.start_gui('normal')
        self.phase('baseline-start'); start = time.monotonic()
        self.wait_good('device-a', start); self.wait_good('device-b', start)
        self.sleep(20); end = time.monotonic(); self.phase('baseline-end')
        baseline = self.records(start)
        for dev, period in (('device-a', 200), ('device-b', 500)):
            for point in self.config['devices'][0]['points']:
                rows = [r for r in baseline if r['message']['device_id']==dev and r['message']['point_id']==point['id']]
                result = self.intervals(rows, period, 20)
                require(result['p95_error_ms']<=150, '采集周期误差超过150ms')
                self.results.setdefault('baseline', {})[dev+'/'+point['id']] = result
        self.results['baseline_window'] = [start,end]
        latencies=[r['received_utc']-datetime.fromisoformat(r['message']['sampled_at'].replace('Z','+00:00')).timestamp() for r in baseline]
        require(latencies and max(latencies)<=2,'正常MQTT接收延迟超过2秒')
        self.results['baseline_latency_max_seconds']=max(latencies)
        self.phase('broker-stop'); self.stop(self.broker,5); self.sleep(10)
        frozen=self.frozen_pending();require(frozen,'Broker停止期间没有形成持久化待发集合')
        save_json(self.directory/'frozen-backlog.json',frozen)
        frozen_ids={row[1] for row in frozen}
        self.phase('broker-restart'); restarted=time.monotonic(); self.start_broker(); self.subscribed()
        self.until(lambda:any(r['message']['message_id'] in frozen_ids for r in self.records(restarted)),max(.01,5-(time.monotonic()-restarted)),'Broker恢复5秒内未补传冻结集合')
        self.results['recovery_first_seconds']=time.monotonic()-restarted
        while any(row[1] in frozen_ids for row in self.frozen_pending(restarted+30)):
            require(time.monotonic()-restarted<=30,'冻结集合30秒内未全部确认')
            self.sleep(.1)
        self.results['frozen_backlog_confirmed_seconds']=time.monotonic()-restarted
        require(self.results['frozen_backlog_confirmed_seconds']<=30,'冻结集合确认观察超过30秒')
        require(any(r['message']['message_id'] not in frozen_ids for r in self.records(restarted)), '补传期间没有继续接收新采样')
        self.sleep(12)
        for mode in ('high','recover','low','recover','nan','normal','disconnect','normal'):
            self.phase('device-'+mode); self.mode(0,mode); self.sleep(4)
        self.stop_gui('normal-stop')
        self.start_gui('broker-unreachable'); self.stop(self.broker,5);self.sleep(3);self.stop_gui('broker-stop-close')
        self.start_broker();self.subscribed()
        self.mode(0,'timeout');self.start_gui('device-timeout');self.sleep(3);self.stop_gui('device-timeout-close')
        self.mode(0,'disconnect');self.mode(1,'disconnect');folder=self.start_gui('initial-unreachable');self.sleep(4.2)
        latest=json.loads((folder/'gui-observations.jsonl').read_text().splitlines()[-1])
        require(all(v=='offline' for v in latest['snapshot']['devices'].values()),'从未响应设备未在门槛后显示离线')
        self.stop_gui('initial-unreachable-close')
        shutil.copy2(self.state/'gateway.db',self.directory/'snapshot.db')
        save_json(self.directory/'results.json', self.results)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('build','state','evidence'):parser.add_argument('--'+name+'-dir',type=Path,required=True)
    args=parser.parse_args();stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
    directory=args.evidence_dir.resolve()/('verification-'+stamp);directory.mkdir(parents=True)
    state=args.state_dir.resolve()/directory.name;state.mkdir(parents=True)
    checks=Checks(directory);scenario=None;summary={'status':'FAIL','visible_window':'NOT_VERIFIED'}
    try:
        save_json(directory/'environment.json',{'platform':platform.platform(),'uid':os.getuid(),'python':sys.version,'state':str(state)})
        summary['archives_before']=verify_archives()
        checks.run('configure',['cmake','-S',str(ROOT),'-B',str(args.build_dir),'-G','Ninja','-DCMAKE_BUILD_TYPE=Debug','-DBUILD_TESTING=ON'])
        checks.run('build',['cmake','--build',str(args.build_dir),'--parallel','3'],timeout=240)
        checks.run('ctest',['ctest','--test-dir',str(args.build_dir),'--output-on-failure'])
        with socket.socket() as probe:probe.bind(('127.0.0.1',18885))
        retry_state=state/'pagination-retry'
        checks.run('pagination-retry',['env','QT_QPA_PLATFORM=offscreen',str(args.build_dir/'test_gui'),
            '--pagination-retry',str(ROOT/'config/gateway.m4.json'),str(retry_state)],timeout=15)
        shutil.copy2(retry_state/'pagination-retry.json',directory/'pagination-retry.json')
        manifest=[{'path':p.relative_to(ROOT).as_posix(),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
            for folder in ('src','include','tests','tools','config') for p in sorted((ROOT/folder).rglob('*')) if p.is_file() and '__pycache__' not in p.parts]
        manifest.append({'path':'CMakeLists.txt','sha256':hashlib.sha256((ROOT/'CMakeLists.txt').read_bytes()).hexdigest()})
        save_json(directory/'source-manifest.json',manifest)
        scenario=GuiScenario(args.build_dir.resolve(),directory,state);scenario.execute()
        summary['archives_after']=verify_archives()
    except Exception as e:summary['error']=str(e);print('M4检查失败：'+str(e),file=sys.stderr,flush=True)
    finally:
        if scenario:
            errors=scenario.cleanup()
            if errors:summary['cleanup_errors']=errors
        if 'error' not in summary and not summary.get('cleanup_errors'):
            try:summary['verification']=check(directory);summary['status']='PASS'
            except Exception as e:summary['error']=str(e)
        save_json(directory/'summary.json',summary)
        save_json(args.evidence_dir.resolve()/'latest-verification.json',{'directory':directory.name,'status':summary['status']})
    print(json.dumps({'status':summary['status'],'directory':str(directory)},ensure_ascii=False),flush=True)
    return 0 if summary['status']=='PASS' else 1

if __name__=='__main__':sys.exit(main())
