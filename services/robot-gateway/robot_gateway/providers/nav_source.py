"""Private nav-source/1 validation; no receipt timestamp is source evidence.

Wire integers stay decimal strings until checked. Shared C++ conformance vectors
are pinned byte-for-byte; this adapter does not extend public robot-model types.
"""
import math
import re

U64=(1<<64)-1

def fields(value,names):
    if not isinstance(value,dict) or set(value)!=set(names.split()):raise ValueError('source fields')
def ident(value):
    if not isinstance(value,str) or not re.fullmatch(r'[A-Za-z0-9_.:-]{1,128}',value):raise ValueError('source identity')
    return value

def uint(value):
    if not isinstance(value,str) or not re.fullmatch(r'0|[1-9][0-9]{0,19}',value) or int(value)>U64:raise ValueError('source uint64')
    return int(value)

def boolean(value):
    if type(value) is not bool:raise ValueError('source boolean')
    return value

def interval(value):
    fields(value,'value_ns uncertainty_ns clock_domain');ident(value['clock_domain'])
    n,u=uint(value['value_ns']),uint(value['uncertainty_ns'])
    if u>n or n+u>U64:raise ValueError('source interval')
    return n-u,n+u

def contains(a,b):
    al,ah=interval(a);bl,bh=interval(b)
    return a['clock_domain']==b['clock_domain'] and al<=bl and ah>=bh

def reset(value):
    fields(value,'source_id source_instance seq');ident(value['source_id']);ident(value['source_instance']);uint(value['seq'])
    return value

def parse_basis(b):
    fields(b,'schema source_id source_instance generation seq boot_id simulated valid reason config_revision reset_ref source_timestamp dependencies')
    if b['schema']!='nav-source/1' or not isinstance(b['reason'],str) or len(b['reason'].encode())>256:raise ValueError('source schema/reason')
    for k in ('source_id','source_instance','boot_id','config_revision'):ident(b[k])
    for k in ('generation','seq'):uint(b[k])
    for k in ('simulated','valid'):boolean(b[k])
    if b['reset_ref'] is not None:reset(b['reset_ref'])
    if b['source_timestamp'] is not None:
        interval(b['source_timestamp'])
        if b['source_timestamp']['clock_domain']!=b['boot_id']:raise ValueError('source boot')
    elif b['valid']:raise ValueError('missing source timestamp')
    deps=b['dependencies']
    if not isinstance(deps,list) or len(deps)>32:raise ValueError('source capacity')
    for d in deps:
        fields(d,'role source_id source_instance generation first_seq last_seq source_timestamp first_timestamp last_timestamp max_gap_ns complete')
        for k in ('role','source_id','source_instance'):ident(d[k])
        for k in ('generation','first_seq','last_seq','max_gap_ns'):uint(d[k])
        boolean(d['complete'])
        first,last=d['first_timestamp'],d['last_timestamp'];fl,fh=interval(first);ll,lh=interval(last)
        a,z=uint(d['first_seq']),uint(d['last_seq']);gap=uint(d['max_gap_ns'])
        if a>z or not contains(d['source_timestamp'],first) or not contains(d['source_timestamp'],last) or fl>ll or fh>lh:raise ValueError('dependency coverage')
        if a==z and (first!=last or gap):raise ValueError('single source coverage')
        if z>a:
            distance=lh-fl
            if gap<max((distance+z-a-1)//(z-a),fh-fl,lh-ll):raise ValueError('impossible gap summary')
        if d['source_timestamp']['clock_domain']!=b['boot_id']:raise ValueError('dependency domain')
        if b['valid'] and (not d['complete'] or not contains(b['source_timestamp'],d['source_timestamp'])):raise ValueError('dependency envelope')
    return b

def parse_policy(p):
    fields(p,'bindings roles')
    if not isinstance(p['bindings'],dict) or not isinstance(p['roles'],dict) or not p['roles']:raise ValueError('policy required')
    for key,value in p['bindings'].items():ident(key);ident(value)
    for key,value in p['roles'].items():
        ident(key);fields(value,'max_age_ns max_gap_ns')
        if not uint(value['max_age_ns']):raise ValueError('zero source age')
        uint(value['max_gap_ns'])
    return p

def valid_until(b,p,*,boot_id,simulated,now_ns,reset_ref=None):
    parse_basis(b);parse_policy(p)
    if type(now_ns) is not int or not 0<=now_ns<=U64:raise ValueError('local now')
    if not b['valid'] or b['boot_id']!=boot_id or b['simulated'] is not simulated:raise ValueError('source validity/boot/mode')
    def bound(x):return p['bindings'].get(x['source_id'])==x['source_instance']
    if not bound(b):raise ValueError('source instance')
    if reset_ref is not None and b['reset_ref']!=reset_ref:raise ValueError('source reset mismatch')
    if b['reset_ref'] is not None and not bound(b['reset_ref']):raise ValueError('reset instance')
    deadline=U64;seen=set();deps=b['dependencies']
    for d in deps:
        role=p['roles'].get(d['role'])
        if role is None or not bound(d) or not d['complete'] or uint(d['max_gap_ns'])>uint(role['max_gap_ns']):raise ValueError('source role/gap/instance')
        end=interval(d['source_timestamp'])[0]+uint(role['max_age_ns'])
        if end>U64:raise ValueError('source deadline overflow')
        deadline=min(deadline,end);seen.add(d['role'])
    if seen!=set(p['roles']):raise ValueError('missing dependency role')
    def same(a,d):return all(a[k]==d[k] for k in ('role','source_id','source_instance','generation'))
    for a in deps:
        for d in deps:
            if not same(a,d) or uint(a['last_seq'])>=uint(d['first_seq']):continue
            if any(same(a,m) and uint(m['first_seq'])>uint(a['last_seq']) and uint(m['last_seq'])<uint(d['first_seq']) for m in deps):continue
            al,ah=interval(a['last_timestamp']);dl,dh=interval(d['first_timestamp'])
            if dl<al or dh<ah or dh-al>uint(p['roles'][a['role']]['max_gap_ns']):raise ValueError('dependency bridge gap')
    if now_ns>=deadline or interval(b['source_timestamp'])[1]>now_ns:raise ValueError('source stale/future')
    return deadline

def pose_geometry(value):
    if value.get('frame')!='map':raise ValueError('pose frame')
    for key in ('x','y','yaw'):
        if type(value.get(key)) not in (int,float) or not math.isfinite(value[key]):raise ValueError('pose geometry')
    if 'header' in value and value['header'].get('frame_id')!='map':raise ValueError('pose header frame')
    if 'pose' in value:
        pos=value['pose']['position'];q=value['pose']['orientation']
        for k in ('x','y','z'):
            if type(pos[k]) not in (int,float) or not math.isfinite(pos[k]):raise ValueError('position')
        for k in ('x','y','z','w'):
            if type(q[k]) not in (int,float) or not math.isfinite(q[k]):raise ValueError('quaternion')
        if abs(sum(x*x for x in q.values())-1)>1e-5:raise ValueError('quaternion norm')
        yaw=math.atan2(2*(q['w']*q['z']+q['x']*q['y']),1-2*(q['y']**2+q['z']**2))
        if abs(value['x']-pos['x'])>1e-9 or abs(value['y']-pos['y'])>1e-9 or abs(value['yaw']-yaw)>1e-9:raise ValueError('flat/nested pose')
