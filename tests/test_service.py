import json
from fastapi.testclient import TestClient
from app.main import app, Base, engine

client=TestClient(app)
H={'Authorization':'Bearer demo-token','X-Tenant-ID':'cobalt-demo'}

def setup_function():
    Base.metadata.drop_all(bind=engine); Base.metadata.create_all(bind=engine)

def test_ingest_replay_is_idempotent():
    rows=[{'member_key':'SYN-M-1','first_name':'Ana','last_name':'Lopez','birth_year':1950,'phone':'(615) 555-0100','preferred_language':'es','care_manager':'Engström K.','risk_level':'High','open_gaps':['GSD'],'outreach_opt_out':'N','enrollment_status':'active'}]
    a=client.post('/v1/admin/ingest',headers=H,json={'source':'quillon','records':rows}).json()
    b=client.post('/v1/admin/ingest',headers=H,json={'source':'quillon','records':rows}).json()
    assert a['inserted']==1 and b['inserted']==0
    assert client.post('/v1/members/resolve',headers=H,json={'member_key':'SYN-M-1'}).status_code==200
    assert client.get('/v1/admin/status',headers=H).json()['golden_records']==1

def test_priority_excludes_optouts_and_unknown():
    rows=[
      {'member_key':'A','first_name':'Ana','last_name':'Lopez','birth_year':1950,'phone':'6155550100','care_manager':'Engström K.','risk_level':'High','open_gaps':['GSD'],'outreach_opt_out':'N','enrollment_status':'active'},
      {'member_key':'B','first_name':'Bea','last_name':'Smith','birth_year':1951,'phone':'6155550101','care_manager':'Engström K.','risk_level':'Very High','open_gaps':['GSD','CBP'],'outreach_opt_out':'yes','enrollment_status':'active'},
      {'member_key':'C','first_name':'Cal','last_name':'Jones','birth_year':1952,'phone':'6155550102','care_manager':'Engström K.','risk_level':'Very High','open_gaps':['GSD'],'outreach_opt_out':'','enrollment_status':'active'}]
    client.post('/v1/admin/ingest',headers=H,json={'records':rows})
    r=client.get('/v1/care-managers/Engström%20K./priority',headers=H).json()
    assert [x['golden_id'] for x in r['data']]
    assert r['count']==1

def test_tenant_isolation():
    rows=[{'member_key':'SYN-M-X','first_name':'A','last_name':'B','birth_year':1950,'phone':'6155550100','care_manager':'X','open_gaps':['CBP'],'outreach_opt_out':'N','enrollment_status':'active'}]
    client.post('/v1/admin/ingest',headers=H,json={'records':rows})
    other={'Authorization':'Bearer other-token','X-Tenant-ID':'other'}
    assert client.post('/v1/members/resolve',headers=other,json={'member_key':'SYN-M-X'}).status_code==404
    mismatched={'Authorization':'Bearer demo-token','X-Tenant-ID':'other'}
    assert client.get('/v1/admin/status',headers=mismatched).status_code==403

def test_claims_are_idempotent_and_do_not_recalculate_gaps():
    member={'member_key':'CLAIM-M','first_name':'Test','last_name':'Member','birth_year':1950,'phone':'6155550109','care_manager':'Engström K.','risk_level':'High','open_gaps':['GSD'],'outreach_opt_out':'N','enrollment_status':'active'}
    client.post('/v1/admin/ingest',headers=H,json={'records':[member]})
    claim={'member_key':'CLAIM-M','code':'A1C-LAB','service_date':'2026-11-04','received_date':'2026-12-09'}
    a=client.post('/v1/admin/claims/ingest',headers=H,json={'records':[claim]}).json()
    b=client.post('/v1/admin/claims/ingest',headers=H,json={'records':[claim]}).json()
    assert a['inserted']==1 and b['duplicates']==1
    assert b['care_gaps_recalculated'] is False
    assert client.post('/v1/members/resolve',headers=H,json={'member_key':'CLAIM-M'}).json()['open_gaps']==['GSD']

def test_nickname_match_merges_and_preserves_both_keys():
    rows=[
      {'member_key':'OLD-KEY','first_name':'Robert','last_name':'Smith','birth_year':1950,'phone':'6155550199','care_manager':'Engström K.','risk_level':'High','open_gaps':['GSD'],'outreach_opt_out':'N','enrollment_status':'active'},
      {'member_key':'NEW-KEY','first_name':'Bob','last_name':'Smith','birth_year':1950,'phone':'(615) 555-0199','care_manager':'Engström K.','risk_level':'High','open_gaps':['GSD'],'outreach_opt_out':'N','enrollment_status':'active'}]
    result=client.post('/v1/admin/ingest',headers=H,json={'records':rows}).json()
    assert result['inserted']==2
    a=client.post('/v1/members/resolve',headers=H,json={'member_key':'OLD-KEY'}).json()
    b=client.post('/v1/members/resolve',headers=H,json={'member_key':'NEW-KEY'}).json()
    assert a['golden_id']==b['golden_id']
    assert client.get('/v1/admin/status',headers=H).json()['golden_records']==1
