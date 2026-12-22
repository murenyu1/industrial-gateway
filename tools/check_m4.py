#!/usr/bin/env python3
"""Recheck M4 raw GUI observations, frozen CSV pages and quiescent SQLite."""
import argparse
import csv
import json
import math
from pathlib import Path
import sqlite3
import sys
from datetime import datetime


def require(condition,message):
    if not condition:raise RuntimeError(message)


def check(directory):
    directory=Path(directory);observations=[];pages=0;display_delays=[];visible_alarms={};actions=[];failure_checks=0
    with sqlite3.connect(f'file:{directory / "snapshot.db"}?mode=ro',uri=True) as db:
        history={r['message_id']:r for (raw,) in db.execute('SELECT payload FROM history') if (r:=json.loads(raw))}
        alarms={r['alarm_id']:r for (raw,) in db.execute('SELECT payload FROM alarm_events') if (r:=json.loads(raw))}
    for path in directory.glob('*/gui-observations.jsonl'):
        rows=[json.loads(line) for line in path.read_text().splitlines()];require(rows,'无GUI观察')
        observations+=rows
        seen=set();previous=None
        for row in rows:
            require(not row.get('error'),'GUI自动化断言失败')
            if row.get('export_failure_checked'):
                require(row['export_failure_path'] in row['message'],'导出错误提示未保留目标路径')
                failure_checks+=1
            require(len(row['history'])==len(row['history_cells']),'历史记录与实际表格行数不符')
            for source,cells in zip(row['history'],row['history_cells']):
                stamp=source['sampled_at'] if 'message_id' in source else source['occurred_at']
                require(row['selected_start']<=stamp<=row['selected_end'],'历史表格未遵守UTC闭区间')
                if row['selected_device']:require(source['device_id']==row['selected_device'],'旧设备历史结果被显示')
                if row['selected_point']:require(source['point_id']==row['selected_point'],'旧点位历史结果被显示')
                for key,actual in source.items():
                    text=cells[key]
                    if actual is None:require(text=='—','历史空值显示错误')
                    elif isinstance(actual,(float,int)):require(float(text)==actual,'历史实际表格数值不符')
                    elif isinstance(actual,str):require(text==actual,'历史实际表格字符串不符')
            require(row['heartbeat_ms']<=500,'GUI事件心跳超过500ms')
            require(row['query_ms']<=2000 and row['export_ms']<=2000,'历史查询/导出超过2秒')
            if 'action_ms' in row:require(row['action_ms']<=500,'GUI操作超过500ms');actions.append(row['action_ms'])
            for cell in row['live_cells']:
                if cell.get('quality')!='good':require(cell.get('value')=='—','无效值显示为真实数字')
                key=cell.get('sequence')
                if key=='0':continue
                if key not in seen:
                    seen.add(key)
                    stamp=datetime.fromisoformat(cell['sampled_at'].replace('Z','+00:00')).timestamp()*1000
                    display_delays.append(row['observed_utc_ms']-stamp)
            for cell in row['alarms_cells']:
                visible_alarms.setdefault(cell['alarm_id'],row['observed_utc_ms'])
            if previous and previous.get('action') in ('next','previous'):
                require(abs(row['page_index']-previous['page_index'])<=1,'快速连续导航跨越多页')
            previous=row
    require(observations,'缺少GUI原始观察')
    beats=sorted(r['heartbeat_ms'] for r in observations)
    require(beats[math.ceil(len(beats)*.95)-1]<=200,'GUI心跳p95超过200ms')
    require(actions and sorted(actions)[math.ceil(len(actions)*.95)-1]<=200,'操作反馈p95超过200ms')
    require(failure_checks>0,'未覆盖异步CSV失败反馈')
    require(display_delays and max(display_delays)<=1000,'实际表格采样到首次显示超过1秒')
    committed={}
    for line in (directory/'committed-alarms.jsonl').read_text().splitlines():
        obs=json.loads(line)
        for event in obs['rows']:committed.setdefault(event['alarm_id'],obs['observed_utc_ms'])
    alarm_delays=[]
    for alarm_id,stamp in committed.items():
        require(alarm_id in visible_alarms,'已提交活动异常未显示：'+alarm_id)
        alarm_delays.append(visible_alarms[alarm_id]-stamp)
    require(alarm_delays and max(alarm_delays)<=1500,'已提交活动异常到实际表格显示超过1.5秒')
    for frozen in directory.glob('*/page-*.json'):
        original=json.loads(frozen.read_text());csv_path=frozen.with_suffix('.csv')
        require(csv_path.exists(),'缺少导出CSV：'+str(csv_path))
        data=csv_path.read_bytes();require(data.startswith(b'\xef\xbb\xbf'),'CSV缺少BOM')
        with csv_path.open(encoding='utf-8-sig',newline='') as f:exported=list(csv.DictReader(f))
        require(len(exported)==len(original),'CSV行数不符')
        for source,row in zip(original,exported):
            for key,value in row.items():
                actual=source.get(key[:-4] if key.endswith('_utc') else key)
                if actual is None:require(value=='','CSV空值不符')
                elif isinstance(actual,(int,float)):require(float(value)==actual,'CSV数值不符')
                else:
                    expected="'"+actual if actual and actual[0] in '=+-@' else actual
                    require(value==expected,'CSV字符串不符：'+key)
            if 'message_id' in source:require(history.get(source['message_id'])==source,'冻结页与持久化历史不符')
            if 'alarm_id' in source:
                require(source['alarm_id'] in alarms,'冻结异常在库中不存在')
                for key in ('device_id','point_id','occurred_at','kind','trigger_value'):
                    require(source[key]==alarms[source['alarm_id']][key],'冻结异常发生字段不符')
        pages+=1
    require(pages>=5,'查询/导出次数不足')
    result={'status':'PASS','observations':len(observations),'csv_pages':pages,'heartbeat_max_ms':max(beats),'heartbeat_p95_ms':beats[math.ceil(len(beats)*.95)-1],
            'sample_display_max_ms':max(display_delays),'alarm_display_max_ms':max(alarm_delays),'observed_alarm_ids':list(committed)}
    (directory/'check-result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    return result


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--evidence-dir',type=Path,required=True);args=parser.parse_args()
    try:print(json.dumps(check(args.evidence_dir),ensure_ascii=False))
    except Exception as e:print(str(e),file=sys.stderr);sys.exit(1)
