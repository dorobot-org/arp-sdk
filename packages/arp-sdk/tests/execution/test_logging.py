import logging
from arp_sdk import Client,Session,TaskHandle
from arp_sdk.testing import ScriptedTransport


def test_rust_events_bridge_once_with_correlation_without_payload(caplog,session_value,motion):
    caplog.set_level(logging.INFO,logger='arp_sdk.native')
    for _ in range(2):
        transport=ScriptedTransport();client=Client(transport=transport)
        try:
            transport.reply('submit_move_to',{'kind':'accepted','value':{'robot_id':'r1','task_id':'task1','service_epoch':'service1'}})
            result=client.submit_move_to(Session(**session_value),{'namespace_id':'ns1','sequence':1},'1',dict(motion,frame='SECRET_PAYLOAD'))
            assert result['kind']=='accepted'
        finally:client.close()
    records=[r for r in caplog.records if r.name=='arp_sdk.native' and getattr(r,'event_kind',None)=='rpc_complete']
    assert len(records)==2
    assert all(r.robot_id=='r1' and r.request_id=='ns1:1' and r.task_id=='task1' for r in records)
    assert 'SECRET_PAYLOAD' not in caplog.text
    assert not any('token' in r.__dict__ or 'payload' in r.__dict__ for r in records)


def test_broken_logging_sink_does_not_change_native_result():
    class Broken(logging.Handler):
        def emit(self,record):raise RuntimeError('broken sink')
    logger=logging.getLogger('arp_sdk.native');previous=logger.level
    handler=Broken();logger.addHandler(handler);logger.setLevel(logging.INFO)
    transport=ScriptedTransport();client=Client(transport=transport)
    try:
        transport.reply('rearm','2')
        assert client.rearm('r1','base',1,'offline test')==2
    finally:
        client.close();logger.removeHandler(handler);logger.setLevel(previous)
