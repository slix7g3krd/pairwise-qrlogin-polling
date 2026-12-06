import pytest
import web.qrlogin as mod

CASES = [
    ("qrl_push_confirm", (1,)),
    ("qrl_expire_refresh", (1,)),
    ("qrl_cancel_state", (1,)),
    ("qrl_one_time_token", (1,)),
    ("qrl_visible_poll", (1,)),
    ("qrl_single_consume", (1,)),
    ("load_qrlogin", (1,)),
    ("build_qrlogin", (1,)),
    ("render_qrlogin", (1,)),
    ("validate_qrlogin", (1,)),
    ("metrics_qrlogin", (1,)),
    ("audit_qrlogin", (1,)),
    ("fallback_qrlogin", (1,)),
    ("determinism_qrlogin", (1,)),
    ("replay_qrlogin", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
