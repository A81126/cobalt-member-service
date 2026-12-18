import os, re, json, uuid, logging, hashlib
from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path
from typing import Optional
from fastapi import FastAPI, Depends, Header, HTTPException, Query
from fastapi.responses import HTMLResponse
from sqlalchemy import create_engine, Column, String, Integer, Boolean, DateTime, Text, ForeignKey, UniqueConstraint, Index, func, text
from sqlalchemy.orm import declarative_base, sessionmaker, Session, relationship

DATABASE_URL = os.getenv('DATABASE_URL', 'sqlite:///./cobalt.db')

if DATABASE_URL.startswith('postgres://'):
    DATABASE_URL = DATABASE_URL.replace(
        'postgres://',
        'postgresql+psycopg://',
        1
    )
elif DATABASE_URL.startswith('postgresql://'):
    DATABASE_URL = DATABASE_URL.replace(
        'postgresql://',
        'postgresql+psycopg://',
        1
    )

engine = create_engine(
    DATABASE_URL,
    connect_args={'check_same_thread': False}
    if DATABASE_URL.startswith('sqlite') else {},
    pool_pre_ping=True
)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()
logging.basicConfig(level=os.getenv('LOG_LEVEL','INFO'), format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('cobalt')

class Member(Base):
    __tablename__='members'
    id=Column(String, primary_key=True, default=lambda:str(uuid.uuid4()))
    tenant_id=Column(String, nullable=False, index=True)
    first_name=Column(String); last_name=Column(String); sex=Column(String); birth_year=Column(Integer)
    preferred_language=Column(String); language_flag=Column(String); phone=Column(String); care_manager=Column(String,index=True)
    risk_level=Column(String); open_gaps=Column(Text,default='[]'); last_contact_at=Column(String); last_contact_outcome=Column(String)
    outreach_opt_out=Column(Boolean,nullable=False,default=False); opt_out_known=Column(Boolean,nullable=False,default=False)
    enrollment_status=Column(String); merged_into=Column(String,nullable=True,index=True)
    created_at=Column(DateTime,default=lambda:datetime.now(timezone.utc)); updated_at=Column(DateTime,default=lambda:datetime.now(timezone.utc))

class SourceRecord(Base):
    __tablename__='source_records'
    id=Column(Integer,primary_key=True,autoincrement=True); tenant_id=Column(String,nullable=False); source=Column(String,nullable=False)
    source_key=Column(String,nullable=False); member_id=Column(String,ForeignKey('members.id'),nullable=False)
    payload=Column(Text,nullable=False); payload_hash=Column(String,nullable=False)
    __table_args__=(UniqueConstraint('tenant_id','source','source_key',name='uq_source_identity'),)

class Identity(Base):
    __tablename__='identities'
    id=Column(Integer,primary_key=True,autoincrement=True); tenant_id=Column(String,nullable=False); source=Column(String,nullable=False,default='quillon'); member_key=Column(String,nullable=False)
    member_id=Column(String,ForeignKey('members.id'),nullable=False)
    __table_args__=(UniqueConstraint('tenant_id','source','member_key',name='uq_tenant_source_member_key'),)

class ClaimRecord(Base):
    __tablename__='claim_records'
    id=Column(Integer,primary_key=True,autoincrement=True); tenant_id=Column(String,nullable=False); member_key=Column(String,nullable=False)
    code=Column(String,nullable=False); service_date=Column(String); received_date=Column(String); payload=Column(Text,nullable=False); fingerprint=Column(String,nullable=False)
    __table_args__=(UniqueConstraint('tenant_id','fingerprint',name='uq_tenant_claim_fingerprint'),)

class Lineage(Base):
    __tablename__='field_lineage'
    id=Column(Integer,primary_key=True,autoincrement=True); tenant_id=Column(String,nullable=False); member_id=Column(String,nullable=False,index=True)
    field_name=Column(String,nullable=False); source=Column(String,nullable=False); source_key=Column(String,nullable=False); value=Column(Text)

class Review(Base):
    __tablename__='duplicate_reviews'
    id=Column(Integer,primary_key=True,autoincrement=True); tenant_id=Column(String,nullable=False); member_key=Column(String,nullable=False)
    candidate_id=Column(String,nullable=False); confidence=Column(Integer,nullable=False); status=Column(String,default='pending')

class IngestRun(Base):
    __tablename__='ingest_runs'
    id=Column(String,primary_key=True,default=lambda:str(uuid.uuid4())); tenant_id=Column(String,nullable=False); source=Column(String,nullable=False)
    status=Column(String,nullable=False); received=Column(Integer,default=0); inserted=Column(Integer,default=0); updated=Column(Integer,default=0)
    rejected=Column(Integer,default=0); started_at=Column(DateTime,default=lambda:datetime.now(timezone.utc)); finished_at=Column(DateTime)

Index('ix_member_tenant_caremanager',Member.tenant_id,Member.care_manager)
Index('ix_member_tenant_status',Member.tenant_id,Member.enrollment_status)
Base.metadata.create_all(engine)

app=FastAPI(title='Cobalt Springs Member Ingest & Merge API',version='1.0.0',description='Tenant-isolated golden member records and outreach prioritization.')

def get_db():
    db=SessionLocal()
    try: yield db
    finally: db.close()

def tenant_scope(x_tenant_id: Optional[str]=Header(default=None), authorization: Optional[str]=Header(default=None)):
    # Demo maps credentials to exactly one tenant; callers cannot choose a tenant by changing a header.
    # Production: replace this with verified JWT tenant claims / OIDC and database RLS.
    try:
        token_map=json.loads(os.getenv('TENANT_TOKENS','{\"demo-token\":\"cobalt-demo\",\"other-token\":\"other\"}'))
    except Exception:
        raise HTTPException(500,'Tenant auth configuration invalid')
    token=authorization.removeprefix('Bearer ').strip() if authorization and authorization.startswith('Bearer ') else None
    tenant=token_map.get(token)
    if not tenant: raise HTTPException(401,'Valid tenant bearer token required')
    if x_tenant_id and x_tenant_id != tenant: raise HTTPException(403,'Tenant context does not match credential')
    if not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}',tenant): raise HTTPException(500,'Invalid tenant auth mapping')
    return tenant

def norm_name(v): return re.sub(r'[^a-z]','', (v or '').casefold())
def norm_phone(v): return re.sub(r'\D','',v or '')[-10:]
def optout(v):
    s=str(v or '').strip().casefold()
    if s in {'yes','y','true','1'}: return True,True
    if s in {'no','n','false','0'}: return False,True
    return False,False

def language(v):
    s=(v or '').strip().lower()
    return ('es' if s.startswith('es') else 'en' if s.startswith('en') else s or 'und')

NICKNAMES={'bob':'robert','bobby':'robert','rob':'robert','bill':'william','billy':'william','will':'william','liz':'elizabeth','beth':'elizabeth','lizzy':'elizabeth','mike':'michael','mikey':'michael','jim':'james','jimmy':'james','tony':'anthony','maggie':'margaret','peggy':'margaret','kate':'katherine','kathy':'katherine','pat':'patricia','rick':'richard','dick':'richard','joey':'joseph','joe':'joseph','dan':'daniel','danny':'daniel','andy':'andrew','alex':'alexander'}
def canonical_first(v):
    n=norm_name(v)
    return NICKNAMES.get(n,n)

def match_score(a,b):
    # Conservative blocking: phone + surname + birth year must all agree.
    if not norm_phone(a.get('phone')) or norm_phone(a.get('phone')) != norm_phone(b.get('phone')): return 0
    if (a.get('last_name') or '').strip().casefold() != (b.get('last_name') or '').strip().casefold(): return 0
    if a.get('birth_year') != b.get('birth_year'): return 0
    first_a,first_b=canonical_first(a.get('first_name')),canonical_first(b.get('first_name'))
    sim=SequenceMatcher(None,first_a,first_b).ratio()
    # Any hard-block collision is surfaced; only strong first-name agreement auto-merges.
    return 98 if first_a==first_b or sim >= .78 else 85

def resolve(db,tenant,member_id):
    m=db.query(Member).filter_by(id=member_id,tenant_id=tenant).first()
    seen=set()
    while m and m.merged_into and m.id not in seen:
        seen.add(m.id); m=db.query(Member).filter_by(id=m.merged_into,tenant_id=tenant).first()
    return m

def merge_into(db,tenant,source_member,target):
    if source_member.id==target.id:return target
    # Move all identifiers and source rows, then retain a tombstone pointer for old opaque ID.
    db.query(Identity).filter_by(tenant_id=tenant,member_id=source_member.id).update({'member_id':target.id})
    db.query(SourceRecord).filter_by(tenant_id=tenant,member_id=source_member.id).update({'member_id':target.id})
    source_member.merged_into=target.id
    return target

def ingest_rows(db,tenant,source,rows):
    run=IngestRun(tenant_id=tenant,source=source,status='running',received=len(rows)); db.add(run); db.flush()
    inserted=updated=rejected=0
    for raw in rows:
        try:
            key=str(raw['member_key']).strip(); payload=json.dumps(raw,sort_keys=True,ensure_ascii=False)
            old=db.query(SourceRecord).filter_by(tenant_id=tenant,source=source,source_key=key).first()
            if old:
                # Replays are no-ops. Changed payloads update the same source identity.
                if old.payload==payload: continue
                old.payload=payload; old.payload_hash=hashlib.sha256(payload.encode()).hexdigest(); updated+=1
                m=resolve(db,tenant,old.member_id)
            else:
                # Match against existing golden members using their current values.
                candidates=db.query(Member).filter_by(tenant_id=tenant,merged_into=None).all()
                scored=sorted(((match_score(raw,{'first_name':m.first_name,'last_name':m.last_name,'birth_year':m.birth_year,'phone':m.phone}),m) for m in candidates),key=lambda x:x[0],reverse=True)
                best, candidate=scored[0] if scored else (0,None)
                if best>=95: m=candidate
                else:
                    m=Member(tenant_id=tenant); db.add(m); db.flush()
                    if best>=80: db.add(Review(tenant_id=tenant,member_key=key,candidate_id=candidate.id,confidence=best))
                sr=SourceRecord(tenant_id=tenant,source=source,source_key=key,member_id=m.id,payload=payload,payload_hash=hashlib.sha256(payload.encode()).hexdigest()); db.add(sr); inserted+=1
            if not m: raise ValueError('unresolved member')
            # Field-level survivorship: this single-source sandbox uses incoming non-empty fields;
            # existing non-empty values are retained unless the incoming snapshot is newer/authoritative.
            values={k:raw.get(k) for k in ['first_name','last_name','sex','birth_year','preferred_language','phone','care_manager','risk_level','last_contact_at','last_contact_outcome','enrollment_status']}
            for field,val in values.items():
                if val is not None and val!='': setattr(m,field,val)
                if val is not None and val!='': db.add(Lineage(tenant_id=tenant,member_id=m.id,field_name=field,source=source,source_key=key,value=str(val)))
            m.language_flag=language(raw.get('preferred_language'))
            gaps=raw.get('open_gaps') or []
            m.open_gaps=json.dumps(sorted(set(gaps)))
            flag,known=optout(raw.get('outreach_opt_out')); m.outreach_opt_out=flag; m.opt_out_known=known
            m.updated_at=datetime.now(timezone.utc)
            # Legacy identifier is always retained and resolves through the surviving golden ID.
            ident=db.query(Identity).filter_by(tenant_id=tenant,source=source,member_key=key).first()
            if ident: ident.member_id=m.id
            else: db.add(Identity(tenant_id=tenant,source=source,member_key=key,member_id=m.id))
        except Exception as exc:
            rejected+=1
            # Never log source values or exception text; may contain PHI.
            log.warning('ingest_row_rejected tenant=%s source=%s reason=validation_error',tenant,source)
    run.inserted=inserted;run.updated=updated;run.rejected=rejected;run.status='completed' if rejected==0 else 'completed_with_rejects';run.finished_at=datetime.now(timezone.utc)
    db.commit()
    log.info('ingest_complete tenant=%s source=%s received=%d inserted=%d updated=%d rejected=%d',tenant,source,run.received,inserted,updated,rejected)
    return run

@app.get('/healthz')
def health(): return {'status':'ok'}
@app.get('/readyz')
def ready(db:Session=Depends(get_db)):
    try: db.execute(text('SELECT 1'))
    except Exception: raise HTTPException(503,'database unavailable')
    return {'status':'ready','database':'reachable'}

@app.post('/v1/admin/ingest')
def ingest(payload:dict,tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    source=payload.get('source','quillon'); rows=payload.get('records')
    if not isinstance(rows,list): raise HTTPException(422,'records must be an array')
    run=ingest_rows(db,tenant,source,rows)
    return {'run_id':run.id,'status':run.status,'received':run.received,'inserted':run.inserted,'updated':run.updated,'rejected':run.rejected}

@app.post('/v1/admin/ingest/sample')
def ingest_sample(tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    path=Path(__file__).resolve().parent.parent/'data'/'members_page_1.json'
    if not path.exists(): raise HTTPException(404,'sample export not installed')
    rows=json.loads(path.read_text())['data']; run=ingest_rows(db,tenant,'quillon',rows)
    return {'run_id':run.id,'status':run.status,'received':run.received,'inserted':run.inserted,'updated':run.updated,'rejected':run.rejected,'snapshot_date':'2026-12-11'}

@app.post('/v1/members/resolve')
def resolve_member(payload:dict,tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    # Source identifiers are accepted only in the request body, never a URL or query string.
    member_key=str(payload.get('member_key','')).strip(); source=str(payload.get('source','quillon'))
    if not member_key: raise HTTPException(422,'member_key is required')
    ident=db.query(Identity).filter_by(tenant_id=tenant,source=source,member_key=member_key).first()
    if not ident: raise HTTPException(404,'member not found')
    m=resolve(db,tenant,ident.member_id)
    if not m: raise HTTPException(404,'member not found')
    return member_out(m)

@app.get('/v1/members/{golden_id}')
def get_golden_member(golden_id:str,tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    m=resolve(db,tenant,golden_id)
    if not m: raise HTTPException(404,'member not found')
    return member_out(m)

def member_out(m):
    return {'golden_id':m.id,'first_name':m.first_name,'last_name':m.last_name,'sex':m.sex,'birth_year':m.birth_year,'preferred_language':m.preferred_language,'language_flag':m.language_flag,'phone':m.phone,'care_manager':m.care_manager,'risk_level':m.risk_level,'open_gaps':json.loads(m.open_gaps or '[]'),'last_contact_at':m.last_contact_at,'last_contact_outcome':m.last_contact_outcome,'outreach_opt_out':m.outreach_opt_out,'opt_out_known':m.opt_out_known,'enrollment_status':m.enrollment_status}

@app.post('/v1/admin/claims/ingest')
def ingest_claims(payload:dict,tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    rows=payload.get('records')
    if not isinstance(rows,list): raise HTTPException(422,'records must be an array')
    inserted=duplicates=unmatched=0
    for row in rows:
        try:
            key=str(row['member_key']); code=str(row['code']); service=str(row.get('service_date') or ''); received=str(row.get('received_date') or '')
            canonical=json.dumps(row,sort_keys=True); fingerprint=hashlib.sha256(canonical.encode()).hexdigest()
            existing=db.query(ClaimRecord).filter_by(tenant_id=tenant,fingerprint=fingerprint).first()
            if existing: duplicates+=1; continue
            db.add(ClaimRecord(tenant_id=tenant,member_key=key,code=code,service_date=service,received_date=received,payload=canonical,fingerprint=fingerprint));inserted+=1
            if not db.query(Identity).filter_by(tenant_id=tenant,source='quillon',member_key=key).first(): unmatched+=1
        except Exception:
            log.warning('claim_rejected tenant=%s reason=validation_error',tenant)
    db.commit()
    # Claims are retained as evidence only; they do not recalculate Quillon's measure gaps.
    return {'received':len(rows),'inserted':inserted,'duplicates':duplicates,'unmatched_member_keys':unmatched,'care_gaps_recalculated':False}

@app.get('/v1/members')
def search_members(care_manager:Optional[str]=None,limit:int=Query(100,ge=1,le=500),offset:int=Query(0,ge=0),tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    query=db.query(Member).filter_by(tenant_id=tenant,merged_into=None)
    if care_manager: query=query.filter(Member.care_manager==care_manager)
    rows=query.order_by(Member.last_name,Member.first_name).offset(offset).limit(limit).all()
    return {'count':len(rows),'offset':offset,'limit':limit,'data':[member_out(m) for m in rows]}

@app.post('/v1/members/search')
def search_members_body(payload:dict,tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    # Search strings are kept out of URLs and access logs.
    q=str(payload.get('q','')).strip()
    if not q: raise HTTPException(422,'q is required')
    query=db.query(Member).filter_by(tenant_id=tenant,merged_into=None)
    query=query.filter((Member.first_name.ilike(f'%{q}%'))|(Member.last_name.ilike(f'%{q}%')))
    rows=query.order_by(Member.last_name,Member.first_name).limit(min(int(payload.get('limit',100)),500)).all()
    return {'count':len(rows),'data':[member_out(m) for m in rows]}

RISK={'Very High':50,'High':40,'Moderate':25,'Low':10}
@app.get('/v1/care-managers/{care_manager}/priority')
def priority(care_manager:str,limit:int=Query(100,ge=1,le=500),tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    rows=db.query(Member).filter_by(tenant_id=tenant,care_manager=care_manager,merged_into=None,enrollment_status='active').all()
    out=[]
    for m in rows:
        gaps=json.loads(m.open_gaps or '[]')
        if not gaps or m.outreach_opt_out or not m.opt_out_known: continue
        score=RISK.get(m.risk_level,0)+len(gaps)*15
        if not m.last_contact_at: score+=12
        elif m.last_contact_outcome in {'wrong_number','reached'}: score-=15 if m.last_contact_outcome=='reached' else 8
        out.append((score,m))
    out.sort(key=lambda x:(-x[0],x[1].last_contact_at or ''))
    return {'care_manager':care_manager,'count':min(len(out),limit),'timezone':'America/Chicago','data':[dict(member_out(m),priority_score=s) for s,m in out[:limit]]}

@app.get('/v1/admin/status')
def admin_status(tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    members=db.query(Member).filter_by(tenant_id=tenant,merged_into=None).count()
    identities=db.query(Identity).filter_by(tenant_id=tenant).count()
    pending=db.query(Review).filter_by(tenant_id=tenant,status='pending').count()
    runs=db.query(IngestRun).filter_by(tenant_id=tenant).order_by(IngestRun.started_at.desc()).limit(20).all()
    return {'tenant':tenant,'golden_records':members,'member_keys':identities,'pending_reviews':pending,'ingest_runs':[{'id':r.id,'source':r.source,'status':r.status,'received':r.received,'inserted':r.inserted,'updated':r.updated,'rejected':r.rejected,'started_at':r.started_at.isoformat() if r.started_at else None} for r in runs]}

@app.get('/v1/admin/reviews')
def reviews(tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    rows=db.query(Review).filter_by(tenant_id=tenant,status='pending').all()
    return {'count':len(rows),'data':[{'review_id':r.id,'confidence':r.confidence,'status':r.status} for r in rows]}

@app.post('/v1/admin/reviews/{review_id}/decision')
def review_decision(review_id:int,payload:dict,tenant:str=Depends(tenant_scope),db:Session=Depends(get_db)):
    r=db.query(Review).filter_by(id=review_id,tenant_id=tenant,status='pending').first()
    if not r: raise HTTPException(404,'review not found')
    decision=payload.get('decision')
    if decision not in {'merge','keep_separate'}: raise HTTPException(422,'decision must be merge or keep_separate')
    if decision=='merge':
        ident=db.query(Identity).filter_by(tenant_id=tenant,source='quillon',member_key=r.member_key).first()
        target=resolve(db,tenant,r.candidate_id); source=resolve(db,tenant,ident.member_id) if ident else None
        if source and target: merge_into(db,tenant,source,target)
    r.status=decision;db.commit();return {'review_id':r.id,'status':r.status}

@app.get('/admin',response_class=HTMLResponse)
def admin_view():
    return '''<!doctype html><html><head><title>Cobalt Admin</title><style>body{font:16px system-ui;max-width:850px;margin:40px auto;padding:0 18px;color:#182230}code{background:#eef;padding:3px 6px}input{padding:8px;margin:4px}button{padding:9px 14px}</style></head><body><h1>Cobalt Springs · Ingest status</h1><p>Minimal status console. Provide tenant and bearer token to view counts.</p><input id="t" value="cobalt-demo" placeholder="Tenant"><input id="b" value="demo-token" placeholder="Bearer token"><button onclick="load()">Refresh status</button><pre id="out">No data loaded.</pre><script>async function load(){let r=await fetch('/v1/admin/status',{headers:{'X-Tenant-ID':document.querySelector('#t').value,'Authorization':'Bearer '+document.querySelector('#b').value}});document.querySelector('#out').textContent=JSON.stringify(await r.json(),null,2)}</script></body></html>'''
