"""#7961 step 1: a resumed run keeps its platform run id; a retry gets a new one.

Progress (and usage) are keyed by the run id, so a HITL / toolkit-auth / pipeline-HITL resume must
continue under the id of the execution it resumes, even when the resume opens a new response row
or mints a new execution generation.
"""
import importlib.util
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location('run_id_7961', ROOT / 'utils' / 'run_id.py')
rid = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rid)


def test_stored_run_id_wins():
    meta = {rid.PLATFORM_RUN_ID_META_KEY: 'stored-id', 'execution_generation': 'g1'}
    assert rid.resume_run_id(meta, 'msg-1') == 'stored-id'


def test_falls_back_to_the_id_the_first_dispatch_derived():
    # A row written before #7961 has no stored id: derive exactly what stamp_predict_run_id derived
    meta = {'execution_generation': 'g1'}
    expected = rid.derived_run_id({'message_id': 'msg-1', 'execution_generation': 'g1'})
    assert rid.resume_run_id(meta, 'msg-1') == expected


def test_resume_payload_id_is_kept_by_the_start_task_seam():
    # stamp_predict_run_id prefers an id already in the payload over deriving a new one
    call = {'kwargs': {rid.PREDICT_RUN_ID_KWARGS_KEY: 'stored-id', 'message_id': 'new-row',
                       'execution_generation': 'fresh-gen'}}
    assert rid.stamp_predict_run_id(call) == 'stored-id'
    assert call['meta'][rid.PLATFORM_RUN_ID_META_KEY] == 'stored-id'


def test_without_a_carried_id_a_new_generation_is_a_new_run():
    # What a resume did before the fix: the new generation produced a different id
    a = rid.derived_run_id({'message_id': 'msg-1', 'execution_generation': 'g1'})
    b = rid.derived_run_id({'message_id': 'msg-1', 'execution_generation': 'g2'})
    assert a != b


def test_resume_captures_the_id_before_the_row_or_generation_changes():
    src = (ROOT / 'rpc' / 'chat_all.py').read_text()
    body = src[src.index('def continue_predict_sio('):src.index('def finalize_timed_out_response(')]
    capture = body.index('resumed_run_id = resume_run_id(')
    assert capture < body.index('create_pipeline_hitl_resume_segments(')
    assert capture < body.index('execution_generation = str(uuid4())')
    assert '**_resumed_run_kwargs(resumed_run_id, rpc_func)' in body


def test_run_start_stores_the_id_and_retry_drops_it():
    stream = (ROOT / 'events' / 'message_stream.py').read_text()
    handler = stream[stream.index("def applications_predict_task_id("):stream.index("def chat_child_message_save(")]
    assert 'PLATFORM_RUN_ID_META_KEY: run_id' in handler
    regen = (ROOT / 'api' / 'v2' / 'regenerate.py').read_text()
    assert 'fresh_meta.pop(PLATFORM_RUN_ID_META_KEY, None)' in regen


def test_a_retry_derives_a_fresh_id_from_the_new_generation():
    # Regenerate writes a new generation and drops the stored id, so the start_task seam derives anew
    old = rid.derived_run_id({'message_id': 'msg-1', 'execution_generation': 'g1'})
    call = {'kwargs': {'message_id': 'msg-1', 'execution_generation': 'g2'}}
    assert rid.stamp_predict_run_id(call) != old


def test_resumed_run_kwargs_only_for_the_application_rpc():
    src = (ROOT / 'rpc' / 'chat_all.py').read_text()
    ns = {}
    exec(src[src.index('def _resumed_run_kwargs('):src.index('def _chat_trigger_kwargs(')], ns)
    fn = ns['_resumed_run_kwargs']
    assert fn('r1', 'applications_predict_sio') == {'platform_run_id': 'r1'}
    assert fn('r1', 'applications_predict_sio_llm') == {}
    assert fn(None, 'applications_predict_sio') == {}
